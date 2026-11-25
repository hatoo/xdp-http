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
                State::Headers | State::ChunkSize | State::Trailers => {
                    self.buf.push(input[0]);
                    input = &input[1..];
                    ensure!(self.buf.len() <= LIMIT, "HTTP headers/line exceed 32 KiB");
                    if matches!(self.state, State::Headers) {
                        if self.buf.ends_with(b"\r\n\r\n") {
                            self.headers()?;
                            self.buf.clear();
                        }
                    } else if self.buf.ends_with(b"\r\n") {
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
    fn headers(&mut self) -> Result<()> {
        let mut headers = [httparse::EMPTY_HEADER; 128];
        let mut response = httparse::Response::new(&mut headers);
        ensure!(
            response.parse(&self.buf)?.is_complete(),
            "incomplete header"
        );
        let status = response.code.unwrap();
        ensure!((100..600).contains(&status), "invalid HTTP status");
        ensure!(status != 101, "protocol upgrades are unsupported");
        if (100..200).contains(&status) {
            return Ok(());
        }
        self.status = status;
        self.close = response.version == Some(0);
        let mut length = None;
        let mut transfer = None;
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
                // Only one field containing one chunked coding is supported. Keep
                // invalid values until after all headers have been validated.
                transfer = Some(transfer.is_none() && value.eq_ignore_ascii_case("chunked"));
            } else if header.name.eq_ignore_ascii_case("connection") {
                // Conservatively reconnect for HTTP/1.0 even if keep-alive is advertised.
                self.close |= value
                    .split(',')
                    .any(|v| v.trim().eq_ignore_ascii_case("close"));
            }
        }
        self.state = if status == 204 || status == 304 {
            State::Done
        } else if let Some(chunked) = transfer {
            ensure!(
                length.is_none(),
                "ambiguous transfer-encoding and content-length"
            );
            ensure!(chunked, "unsupported transfer-encoding");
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

    fn check_splits(bytes: &[u8], error: Option<&str>, status: u16, close: bool) {
        for split in 0..=bytes.len() {
            let mut r = Response::default();
            let result = r
                .feed(&bytes[..split])
                .and_then(|()| r.feed(&bytes[split..]));
            assert_eq!(
                result.as_ref().err().map(ToString::to_string).as_deref(),
                error,
                "split={split}, bytes={bytes:?}"
            );
            assert_eq!(r.status, status, "split={split}");
            assert_eq!(r.close, close, "split={split}");
            if result.is_ok() {
                assert!(r.done(), "split={split}");
                r.eof().unwrap();
            }
        }
    }

    #[test]
    fn transfer_coding_is_one_case_insensitive_token() {
        for value in ["chunked", "CHuNkEd", "\t chunked \t", "\u{a0}chunked\u{a0}"] {
            let wire = format!(
                "HTTP/1.1 200 OK\r\ntRaNsFeR-EnCoDiNg: {value}\r\nConnection: CLOSE\r\n\r\n3;foo=bar\r\nabc\r\n0\r\nX-Trailer: yes\r\n\r\n"
            );
            check_splits(wire.as_bytes(), None, 200, true);
        }
        for value in [
            "",
            " \t",
            ",",
            ",chunked",
            "chunked,",
            "chunked, chunked",
            "gzip, chunked",
            "chunked, gzip",
            "chunked;foo=bar",
            "chunk ed",
            "ch\u{fc}nked",
            "gzip\r\nTransfer-Encoding: chunked",
            "chunked\r\nTransfer-Encoding: chunked",
            "\r\nTransfer-Encoding: chunked",
            "chunked\r\nTransfer-Encoding:",
        ] {
            let wire = format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: {value}\r\n\r\n");
            check_splits(
                wire.as_bytes(),
                Some("unsupported transfer-encoding"),
                200,
                false,
            );
        }
    }

    #[test]
    fn transfer_coding_preserves_header_error_precedence() {
        for (headers, error) in [
            (
                "Content-Length: 0\r\nTransfer-Encoding: gzip",
                "ambiguous transfer-encoding and content-length",
            ),
            (
                "Transfer-Encoding: gzip\r\nContent-Length: 0",
                "ambiguous transfer-encoding and content-length",
            ),
            (
                "Transfer-Encoding: gzip\r\nContent-Length: bad",
                "invalid content-length",
            ),
            (
                "Transfer-Encoding: chunked\r\nContent-Length: 0\r\nContent-Length: 0",
                "duplicate content-length",
            ),
        ] {
            let wire = format!("HTTP/1.1 200 OK\r\n{headers}\r\n\r\n");
            check_splits(wire.as_bytes(), Some(error), 200, false);
        }
        let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\nX-Test: ".to_vec();
        wire.extend_from_slice(b"\xff\r\n\r\n");
        let error = std::str::from_utf8(&wire[wire.len() - 5..wire.len() - 4])
            .unwrap_err()
            .to_string();
        check_splits(&wire, Some(&error), 200, false);
    }

    #[test]
    fn transfer_coding_preserves_no_body_and_informational_handling() {
        for status in [204, 304] {
            let wire = format!(
                "HTTP/1.1 {status} No Body\r\nTransfer-Encoding: gzip, chunked\r\nContent-Length: 9\r\n\r\n"
            );
            check_splits(wire.as_bytes(), None, status, false);
            let wire = format!(
                "HTTP/1.1 {status} No Body\r\nTransfer-Encoding: gzip\r\nContent-Length: bad\r\n\r\n"
            );
            check_splits(
                wire.as_bytes(),
                Some("invalid content-length"),
                status,
                false,
            );
        }
        check_splits(
            b"HTTP/1.1 103 Early Hints\r\nTransfer-Encoding: gzip\r\nContent-Length: bad\r\nX-Test: \xff\r\n\r\nHTTP/1.1 200 OK\r\nTransfer-Encoding: CHUNKED\r\n\r\n0\r\n\r\n",
            None,
            200,
            false,
        );
    }

    #[test]
    fn chunked_completion_requires_the_final_trailer_terminator() {
        let wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3;foo=bar\r\nabc\r\n0\r\nX-Trailer: yes\r\n\r\n";
        for end in 0..wire.len() {
            let mut r = Response::default();
            r.feed(&wire[..end]).unwrap();
            assert!(!r.done(), "end={end}");
            assert!(r.eof().is_err(), "end={end}");
        }
        check_splits(wire, None, 200, false);
        let mut extra = wire.to_vec();
        extra.push(b'x');
        check_splits(&extra, Some("unsolicited bytes after response"), 200, false);
    }

    #[test]
    fn comma_heavy_transfer_coding_is_rejected_within_the_header_limit() {
        let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: ".to_vec();
        wire.resize(LIMIT - 4, b',');
        wire.extend_from_slice(b"\r\n\r\n");
        for fragment in [1, 31, LIMIT] {
            let mut r = Response::default();
            let error = wire
                .chunks(fragment)
                .try_for_each(|chunk| r.feed(chunk))
                .unwrap_err();
            assert_eq!(error.to_string(), "unsupported transfer-encoding");
            assert!(!r.done());
        }
        wire.insert(LIMIT - 4, b',');
        let error = Response::default().feed(&wire).unwrap_err();
        assert_eq!(error.to_string(), "HTTP headers/line exceed 32 KiB");
    }
}
