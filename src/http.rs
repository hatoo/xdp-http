use anyhow::{Result, bail, ensure};

const LIMIT: usize = 32 * 1024;
#[derive(Debug)]
enum State {
    Headers,
    Fixed(u64),
    UntilEof,
    ChunkSize,
    Chunk(u64),
    ChunkCrlf(usize),
    Trailers,
    Done,
}

#[derive(Debug)]
pub struct Response {
    state: State,
    buf: Vec<u8>,
    trailer_bytes: usize,
    pub status: u16,
    pub close: bool,
}
impl Default for Response {
    fn default() -> Self {
        Self {
            state: State::Headers,
            buf: Vec::new(),
            trailer_bytes: 0,
            status: 0,
            close: false,
        }
    }
}
impl Response {
    pub fn done(&self) -> bool {
        matches!(self.state, State::Done)
    }
    pub fn eof(&mut self) -> Result<()> {
        if matches!(self.state, State::UntilEof) {
            self.state = State::Done;
        }
        ensure!(self.done(), "truncated HTTP response");
        Ok(())
    }
    pub fn feed(&mut self, mut input: &[u8]) -> Result<()> {
        while !input.is_empty() {
            match self.state {
                State::Headers => {
                    // Scan only new bytes, plus the possible delimiter spanning
                    // the previous fragment. Complete headers need no copy.
                    let available = &input[..input.len().min(LIMIT + 1 - self.buf.len())];
                    let end = header_end(&self.buf, available);
                    let used = end.unwrap_or(available.len());
                    ensure!(
                        self.buf.len() + used <= LIMIT,
                        "HTTP headers/line exceed 32 KiB"
                    );
                    if self.buf.is_empty() && end.is_some() {
                        self.headers(&input[..used])?;
                    } else {
                        self.buf.extend_from_slice(&input[..used]);
                        if end.is_some() {
                            let mut buf = std::mem::take(&mut self.buf);
                            self.headers(&buf)?;
                            buf.clear();
                            self.buf = buf;
                        }
                    }
                    input = &input[used..];
                }
                State::ChunkSize | State::Trailers => {
                    self.buf.push(input[0]);
                    input = &input[1..];
                    ensure!(self.buf.len() <= LIMIT, "HTTP headers/line exceed 32 KiB");
                    if self.buf.ends_with(b"\r\n") {
                        if matches!(self.state, State::ChunkSize) {
                            let line = std::str::from_utf8(&self.buf[..self.buf.len() - 2])?;
                            let size = line.split(';').next().unwrap();
                            ensure!(
                                !size.is_empty() && size.bytes().all(|b| b.is_ascii_hexdigit()),
                                "bad chunk size"
                            );
                            let size = u64::from_str_radix(size, 16)?;
                            self.state = if size == 0 {
                                State::Trailers
                            } else {
                                State::Chunk(size)
                            };
                        } else {
                            self.trailer_bytes += self.buf.len();
                            ensure!(self.trailer_bytes <= LIMIT, "trailers exceed 32 KiB");
                            if self.buf == b"\r\n" {
                                self.state = State::Done;
                            } else {
                                ensure!(self.buf.contains(&b':'), "invalid trailer");
                            }
                        }
                        self.buf.clear();
                    }
                }
                State::Fixed(left) | State::Chunk(left) => {
                    let n = left.min(input.len() as u64);
                    input = &input[n as usize..];
                    self.state = match self.state {
                        State::Fixed(_) if n == left => State::Done,
                        State::Fixed(_) => State::Fixed(left - n),
                        _ if n == left => State::ChunkCrlf(0),
                        _ => State::Chunk(left - n),
                    };
                }
                State::ChunkCrlf(pos) => {
                    ensure!(input[0] == b"\r\n"[pos], "missing chunk CRLF");
                    input = &input[1..];
                    self.state = if pos == 0 {
                        State::ChunkCrlf(1)
                    } else {
                        State::ChunkSize
                    };
                }
                State::UntilEof => return Ok(()),
                State::Done => bail!("unsolicited bytes after response"),
            }
        }
        Ok(())
    }
    fn headers(&mut self, bytes: &[u8]) -> Result<()> {
        let mut headers = [httparse::EMPTY_HEADER; 128];
        let mut response = httparse::Response::new(&mut headers);
        ensure!(response.parse(bytes)?.is_complete(), "incomplete header");
        let status = response.code.unwrap();
        ensure!((100..600).contains(&status), "invalid HTTP status");
        ensure!(status != 101, "protocol upgrades are unsupported");
        if (100..200).contains(&status) {
            return Ok(());
        }
        self.status = status;
        self.close = response.version == Some(0);
        let mut length = None;
        let mut transfer = Vec::new();
        for header in response.headers {
            let value = std::str::from_utf8(header.value)?.trim();
            if header.name.eq_ignore_ascii_case("content-length") {
                ensure!(length.is_none(), "duplicate content-length");
                ensure!(
                    !value.is_empty() && value.bytes().all(|b| b.is_ascii_digit()),
                    "invalid content-length"
                );
                length = Some(value.parse::<u64>()?);
            } else if header.name.eq_ignore_ascii_case("transfer-encoding") {
                transfer.extend(value.split(',').map(|v| v.trim().to_ascii_lowercase()));
            } else if header.name.eq_ignore_ascii_case("connection") {
                // Conservatively reconnect for HTTP/1.0 even if keep-alive is advertised.
                self.close |= value
                    .split(',')
                    .any(|v| v.trim().eq_ignore_ascii_case("close"));
            }
        }
        self.state = if status == 204 || status == 304 {
            State::Done
        } else if !transfer.is_empty() {
            ensure!(
                length.is_none(),
                "ambiguous transfer-encoding and content-length"
            );
            ensure!(transfer == ["chunked"], "unsupported transfer-encoding");
            State::ChunkSize
        } else if let Some(n) = length {
            if n == 0 { State::Done } else { State::Fixed(n) }
        } else {
            self.close = true;
            State::UntilEof
        };
        Ok(())
    }
}

// Return the number of new bytes through the first CRLFCRLF. A partial header
// never contains a full delimiter, so only its last three bytes can matter.
fn header_end(previous: &[u8], input: &[u8]) -> Option<usize> {
    const END: &[u8] = b"\r\n\r\n";
    for used in 1..=input.len().min(3) {
        if previous.ends_with(&END[..4 - used]) && input[..used] == END[4 - used..] {
            return Some(used);
        }
    }
    input.windows(4).position(|part| part == END).map(|p| p + 4)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fragmented(bytes: &[u8]) -> Response {
        let mut r = Response::default();
        for b in bytes {
            r.feed(&[*b]).unwrap();
        }
        r
    }
    #[test]
    fn fixed_and_informational() {
        let r = fragmented(
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
        );
        assert!(r.done());
        assert_eq!(r.status, 200);
        assert!(!r.close);
    }
    #[test]
    fn chunks_and_trailers() {
        let r = fragmented(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3;foo=bar\r\nabc\r\n2\r\nde\r\n0\r\nX-Foo: yes\r\n\r\n");
        assert!(r.done());
    }
    #[test]
    fn close_delimited() {
        let mut r = fragmented(b"HTTP/1.0 200 OK\r\n\r\nhello");
        assert!(!r.done());
        r.eof().unwrap();
        assert!(r.done());
        assert!(r.close);
    }
    #[test]
    fn truncation_and_ambiguity() {
        let mut r = fragmented(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nabc");
        assert!(r.eof().is_err());
        for bytes in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nContent-Length: 1\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX"[..],
        ] {
            assert!(Response::default().feed(bytes).is_err());
        }
    }
    #[test]
    fn bounded_headers_and_streaming_body() {
        assert!(Response::default().feed(&vec![b'x'; LIMIT + 1]).is_err());
        let mut r = fragmented(b"HTTP/1.1 200 OK\r\nContent-Length: 1048576\r\n\r\n");
        for _ in 0..1024 {
            r.feed(&[0; 1024]).unwrap();
        }
        assert!(r.done());
        assert!(r.buf.is_empty());
    }
    #[test]
    fn all_split_boundaries() {
        let bytes = b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n";
        for split in 0..=bytes.len() {
            let mut r = Response::default();
            r.feed(&bytes[..split]).unwrap();
            r.feed(&bytes[split..]).unwrap();
            assert!(r.done(), "split={split}");
            assert_eq!(r.status, 200);
        }
    }
    #[test]
    fn no_body_and_connection_close() {
        for bytes in [
            &b"HTTP/1.1 204 No Content\r\n\r\n"[..],
            &b"HTTP/1.1 304 Not Modified\r\nContent-Length: 100\r\n\r\n"[..],
        ] {
            assert!(fragmented(bytes).done());
        }
        let r = fragmented(
            b"HTTP/1.1 500 Error\r\nContent-Length: 0\r\nConnection: upgrade, CLOSE\r\n\r\n",
        );
        assert!(r.done());
        assert!(r.close);
        assert_eq!(r.status, 500);
    }
    #[test]
    fn rejects_upgrade_and_extra_bytes() {
        for bytes in [
            &b"HTTP/1.1 101 Switching Protocols\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nextra"[..],
            &b"HTTP/1.1 999 Bad\r\nContent-Length: 0\r\n\r\n"[..],
        ] {
            assert!(Response::default().feed(bytes).is_err());
        }
    }

    #[test]
    fn response_framing_at_every_pair_of_splits() {
        for bytes in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello"[..],
            &b"HTTP/1.1 103 Early Hints\r\nLink: </a>\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\nX: yes\r\n\r\n"[..],
            &b"HTTP/1.0 200 OK\r\n\r\nhello"[..],
        ] {
            for first in 0..=bytes.len() {
                for second in first..=bytes.len() {
                    let mut r = Response::default();
                    for part in [&bytes[..first], &bytes[first..second], &bytes[second..]] {
                        r.feed(part).unwrap();
                    }
                    if bytes.starts_with(b"HTTP/1.0") {
                        assert!(!r.done());
                        r.eof().unwrap();
                        assert!(r.close);
                    }
                    assert!(r.done(), "first={first}, second={second}");
                    assert_eq!(r.status, if bytes.starts_with(b"HTTP/1.1 103") { 204 } else { 200 });
                }
            }
        }
    }

    #[test]
    fn header_limit_excludes_the_body_and_resets_after_informational() {
        for size in [LIMIT, LIMIT + 1] {
            let mut bytes = b"HTTP/1.1 200 OK\r\nContent-Length: 65536\r\nX-Padding: ".to_vec();
            bytes.resize(size - 4, b'x');
            bytes.extend_from_slice(b"\r\n\r\n");
            bytes.resize(size + 65536, b'b');
            for split in [0, 1, size - 4, size - 3, size - 2, size - 1, size, size + 1] {
                let mut r = Response::default();
                let result = r
                    .feed(&bytes[..split])
                    .and_then(|_| r.feed(&bytes[split..]));
                if size == LIMIT {
                    result.unwrap();
                    assert!(r.done());
                    assert_eq!(r.status, 200);
                    assert!(r.buf.is_empty());
                } else {
                    assert_eq!(
                        result.unwrap_err().to_string(),
                        "HTTP headers/line exceed 32 KiB"
                    );
                }
            }
        }
        let mut bytes = b"HTTP/1.1 103 Early Hints\r\nX-Padding: ".to_vec();
        bytes.resize(LIMIT - 4, b'x');
        bytes.extend_from_slice(b"\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        for chunk in [1, 3, 127, LIMIT, bytes.len()] {
            let mut r = Response::default();
            for part in bytes.chunks(chunk) {
                r.feed(part).unwrap();
            }
            assert!(r.done());
            assert_eq!(r.status, 200);
        }
    }

    #[test]
    fn malformed_headers_and_extra_responses_fail_at_every_split() {
        for bytes in [
            &b"HTTP/1.1 200 OK\r\nContent-Length: -1\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nContent-Length: 0\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 1\r\n\r\nx"[..],
            &b"HTTP/1.1 200 OK\r\nX: \xff\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nBad field: x\r\n\r\n"[..],
            &b"HTTP/1.1 101 Switching Protocols\r\n\r\n"[..],
            &b"HTTP/1.1 099 Bad\r\n\r\n"[..],
            &b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"[..],
        ] {
            for split in 0..=bytes.len() {
                let mut r = Response::default();
                assert!(
                    r.feed(&bytes[..split]).and_then(|_| r.feed(&bytes[split..])).is_err(),
                    "split={split}, bytes={bytes:?}"
                );
            }
        }
    }

    #[test]
    fn partial_headers_and_bodies_never_complete_early() {
        let bytes = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello";
        for prefix in 0..bytes.len() {
            for chunk in [1, 2, 7, bytes.len()] {
                let mut r = Response::default();
                for part in bytes[..prefix].chunks(chunk) {
                    r.feed(part).unwrap();
                }
                assert!(!r.done());
                assert!(r.eof().is_err());
                r.feed(&bytes[prefix..]).unwrap();
                assert!(r.done());
            }
        }
    }
}
