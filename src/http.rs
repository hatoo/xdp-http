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
    pub fn reset(&mut self) {
        self.state = State::Headers;
        // A rejected line can grow the buffer past LIMIT before feed returns.
        // Retain only storage that a valid response could have needed.
        if self.buf.capacity() > LIMIT {
            self.buf = Vec::new();
        } else {
            self.buf.clear();
        }
        self.trailer_bytes = 0;
        self.status = 0;
        self.close = false;
    }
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

    fn same_state(actual: &Response, expected: &Response) {
        assert_eq!(
            format!("{:?}", actual.state),
            format!("{:?}", expected.state)
        );
        assert_eq!(actual.buf, expected.buf);
        assert_eq!(actual.trailer_bytes, expected.trailer_bytes);
        assert_eq!(actual.status, expected.status);
        assert_eq!(actual.close, expected.close);
    }

    fn compare_response(actual: &mut Response, bytes: &[u8], split: usize) {
        let mut expected = Response::default();
        for part in [&bytes[..split], &bytes[split..]] {
            let a = actual.feed(part).map_err(|e| e.to_string());
            let b = expected.feed(part).map_err(|e| e.to_string());
            assert_eq!(a, b);
            same_state(actual, &expected);
            if a.is_err() {
                return;
            }
        }
        assert_eq!(
            actual.eof().map_err(|e| e.to_string()),
            expected.eof().map_err(|e| e.to_string())
        );
        same_state(actual, &expected);
    }

    #[test]
    fn reused_responses_match_fresh_at_every_split() {
        let cases: &[&[u8]] = &[
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3;ext=x\r\nabc\r\n0\r\nX-T: yes\r\n\r\n",
            b"HTTP/1.0 200 OK\r\n\r\neof body",
            b"HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            b"HTTP/1.1 204 No Content\r\n\r\n",
            b"HTTP/1.1 304 Not Modified\r\nContent-Length: 100\r\n\r\n",
            b"HTTP/1.1 503 Error\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            b"HTTP/1.1 101 Switching Protocols\r\n\r\n",
            b"HTTP/1.1 999 Invalid\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\nContent-Length: 3\r\n\r\nabc",
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\nextra",
            b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nshort",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nabX",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\ninvalid\r\n\r\n",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\ng\r\n",
            b"HTTP/1.1 200 OK\r\nContent-Length: ",
        ];
        for previous in cases {
            for next in cases {
                for split in 0..=next.len() {
                    let mut response = Response::default();
                    // Include both successful and failed prior lifecycles.
                    let _ = response.feed(previous);
                    let _ = response.eof();
                    response.reset();
                    same_state(&response, &Response::default());
                    compare_response(&mut response, next, split);
                }
            }
        }
    }

    #[test]
    fn reset_abandons_every_partial_response_state() {
        let cases: &[&[u8]] = &[
            b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello",
            b"HTTP/1.0 200 OK\r\n\r\neof body",
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\nX-T: yes\r\n\r\n",
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 204 No Content\r\n\r\n",
        ];
        for bytes in cases {
            for split in 0..=bytes.len() {
                let mut response = Response::default();
                response.feed(&bytes[..split]).unwrap();
                // Socket resets and timeouts abandon a response at any byte.
                response.reset();
                same_state(&response, &Response::default());
                for next in cases {
                    for byte in *next {
                        response.feed(&[*byte]).unwrap();
                    }
                    response.eof().unwrap();
                    assert!(response.done());
                    response.reset();
                }
            }
        }
    }

    #[test]
    fn reset_retains_bounded_storage_and_releases_oversized_errors() {
        let bytes = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        let mut response = fragmented(bytes);
        let pointer = response.buf.as_ptr();
        let capacity = response.buf.capacity();
        assert!(capacity > 0 && capacity <= LIMIT);
        for _ in 0..10 {
            response.reset();
            assert_eq!(response.buf.as_ptr(), pointer);
            assert_eq!(response.buf.capacity(), capacity);
            same_state(&response, &Response::default());
            response.feed(bytes).unwrap();
            assert!(response.done());
        }
        response.reset();
        assert!(response.feed(&vec![b'x'; LIMIT + 1]).is_err());
        assert!(response.buf.capacity() > LIMIT);
        response.reset();
        assert_eq!(response.buf.capacity(), 0);
        same_state(&response, &Response::default());
        response.feed(bytes).unwrap();
        assert!(response.done());
    }

    #[test]
    fn reset_restores_trailer_budget() {
        let mut wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nX:".to_vec();
        wire.resize(wire.len() + LIMIT - 6, b'a');
        wire.extend_from_slice(b"\r\n\r\n");
        let mut response = Response::default();
        for _ in 0..3 {
            response.feed(&wire).unwrap();
            assert!(response.done());
            assert_eq!(response.trailer_bytes, LIMIT);
            assert_eq!(response.buf.capacity(), LIMIT);
            response.reset();
            assert_eq!(response.buf.capacity(), LIMIT);
            same_state(&response, &Response::default());
        }
        // Exceed the aggregate budget without exceeding the line size.
        wire.truncate(wire.len() - 2);
        wire.extend_from_slice(b"Y:\r\n\r\n");
        assert!(response.feed(&wire).is_err());
        response.reset();
        same_state(&response, &Response::default());
        compare_response(&mut response, b"HTTP/1.1 204 No Content\r\n\r\n", 12);
    }
}
