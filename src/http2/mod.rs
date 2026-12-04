//! h2c prior knowledge over the worker's smoltcp socket. No async runtime or
//! kernel TCP sockets. Framing and stream lifecycle are adapted from shb's
//! approach; HPACK/status helpers retain its MIT notice in LICENSE-shb.
pub mod hpack;
pub(crate) mod status;
mod streams;

use crate::Stats;
use anyhow::{Result, bail, ensure};
use hdrhistogram::Histogram;
use std::time::{Duration, Instant};
use streams::Streams;

const MAX_FRAME: usize = 16384;
const MAX_HEADERS: usize = 32768;
const MAX_OUTPUT: usize = 262144;
const WINDOW: u32 = 1 << 20;
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
struct Stream {
    started: Instant,
    status: Option<u16>,
    received: u32,
    body: u64,
    length: Option<u64>,
}
#[derive(Default)]
struct Headers {
    active: Option<(u32, bool)>,
    block: Vec<u8>,
}
impl Headers {
    fn extend(&mut self, bytes: &[u8]) -> Result<()> {
        let len = self.block.len() + bytes.len();
        ensure!(len <= MAX_HEADERS, "response headers too large");
        if len > self.block.capacity() {
            // Ordinary Vec growth can exceed MAX_HEADERS (e.g. 20 KiB ->
            // 40 KiB). Bound capacity as well as length before retaining it.
            let capacity = len.max(self.block.capacity() * 2).min(MAX_HEADERS);
            self.block.reserve_exact(capacity - self.block.len());
        }
        self.block.extend_from_slice(bytes);
        Ok(())
    }
}
pub struct Client {
    input: Vec<u8>,
    output: Vec<u8>,
    sent: usize,
    streams: Streams<Stream>,
    next: u32,
    max_streams: u32,
    ready: bool,
    settings_ack: bool,
    goaway: bool,
    headers: Headers,
    received: u32,
    table_size: u32,
    table_update: Option<u32>,
}
impl Client {
    pub fn new() -> Self {
        let mut c = Self {
            input: Vec::new(),
            output: PREFACE.to_vec(),
            sent: 0,
            streams: Streams::new(),
            next: 1,
            max_streams: u32::MAX,
            ready: false,
            settings_ack: false,
            goaway: false,
            headers: Headers::default(),
            received: 0,
            table_size: 4096,
            table_update: None,
        };
        let mut settings = Vec::new();
        for (id, value) in [(1u16, 0u32), (2, 0), (4, WINDOW), (6, MAX_HEADERS as u32)] {
            settings.extend_from_slice(&id.to_be_bytes());
            settings.extend_from_slice(&value.to_be_bytes());
        }
        c.frame(4, 0, 0, &settings);
        c.credit(0, WINDOW - 65535);
        c
    }
    pub fn active(&self) -> usize {
        self.streams.len()
    }
    pub fn ready(&self) -> bool {
        self.ready && self.settings_ack
    }
    pub fn retired(&self) -> bool {
        self.goaway || self.next > 0x7fff_ffff
    }
    pub fn output(&self) -> &[u8] {
        &self.output[self.sent..]
    }
    pub fn consume(&mut self, n: usize) {
        self.sent += n;
        if self.sent == self.output.len() {
            self.output.clear();
            self.sent = 0;
        }
    }
    fn frame(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        let len = (payload.len() as u32).to_be_bytes();
        let id = stream.to_be_bytes();
        self.output.extend_from_slice(&[
            len[1], len[2], len[3], kind, flags, id[0], id[1], id[2], id[3],
        ]);
        self.output.extend_from_slice(payload);
    }
    fn request_headers(&mut self, id: u32, block: &[u8]) {
        let chunks = block.chunks(MAX_FRAME);
        let count = chunks.len();
        for (i, chunk) in chunks.enumerate() {
            self.frame(
                if i == 0 { 1 } else { 9 },
                u8::from(i == 0) | if i + 1 == count { 4 } else { 0 },
                id,
                chunk,
            );
        }
    }
    fn credit(&mut self, stream: u32, n: u32) {
        self.frame(8, 0, stream, &n.to_be_bytes());
    }
    pub fn start(&mut self, block: &[u8], limit: usize, now: Instant, stats: &mut Stats) {
        // Don't queue requests behind a blocked TCP send. Control frames also
        // share this bounded queue; feed rejects a peer that floods it.
        if !self.output().is_empty() || !self.ready() || self.retired() {
            return;
        }
        while self.streams.len() < limit.min(self.max_streams as usize)
            && self.output.len() + block.len() + 32 <= MAX_OUTPUT
            && !self.retired()
        {
            let id = self.next;
            self.next += 2;
            if let Some(size) = self.table_update.take() {
                let mut prefix = Vec::with_capacity(block.len() + 6);
                hpack::size_update(&mut prefix, size);
                prefix.extend_from_slice(block);
                self.request_headers(id, &prefix);
            } else {
                self.request_headers(id, block);
            }
            self.streams.insert(
                id,
                Stream {
                    started: now,
                    status: None,
                    received: 0,
                    body: 0,
                    length: None,
                },
            );
            stats.started += 1;
        }
    }
    pub fn fail(&mut self, stats: &mut Stats) {
        stats.errors += self.streams.len() as u64;
        self.streams.clear();
    }
    pub fn expire(&mut self, now: Instant, timeout: Duration, stats: &mut Stats) {
        // IDs and start times increase together. Once the oldest remaining
        // stream is not due, no newer request can be due either. Completed or
        // reset streams have already been removed, including out-of-order ones.
        while let Some((id, stream)) = self.streams.first() {
            if now.duration_since(stream.started) < timeout {
                break;
            }
            self.streams.remove(id);
            stats.errors += 1;
            stats.timeouts += 1;
            if self.output.len() + 13 <= MAX_OUTPUT {
                self.frame(3, 0, id, &8u32.to_be_bytes());
            } else {
                self.goaway = true;
            }
        }
    }
    pub fn feed(
        &mut self,
        data: &[u8],
        now: Instant,
        stats: &mut Stats,
        hist: &mut Histogram<u64>,
    ) -> Result<()> {
        // Whole frames are parsed directly from smoltcp's receive buffer.
        // Copy only a trailing partial frame, or complete an earlier fragment.
        if self.input.is_empty() {
            let used = self.parse_frames(data, now, stats, hist)?;
            self.input.extend_from_slice(&data[used..]);
            return Ok(());
        }
        self.input.extend_from_slice(data);
        let mut input = std::mem::take(&mut self.input);
        let used = self.parse_frames(&input, now, stats, hist)?;
        input.drain(..used);
        self.input = input;
        Ok(())
    }
    fn parse_frames(
        &mut self,
        input: &[u8],
        now: Instant,
        stats: &mut Stats,
        hist: &mut Histogram<u64>,
    ) -> Result<usize> {
        let mut pos = 0;
        while input.len() - pos >= 9 {
            let h = &input[pos..pos + 9];
            let len = ((h[0] as usize) << 16) | ((h[1] as usize) << 8) | h[2] as usize;
            let (kind, flags) = (h[3], h[4]);
            let stream = u32::from_be_bytes(h[5..9].try_into().unwrap()) & 0x7fff_ffff;
            ensure!(len <= MAX_FRAME, "HTTP/2 frame exceeds advertised limit");
            ensure!(
                self.ready || (kind == 4 && flags & 1 == 0),
                "server preface must be SETTINGS; is h2c enabled?"
            );
            if input.len() - pos < len + 9 {
                break;
            }
            ensure!(
                self.headers.active.is_none() || kind == 9,
                "interleaved header block"
            );
            self.on_frame(
                kind,
                flags,
                stream,
                &input[pos + 9..pos + 9 + len],
                now,
                stats,
                hist,
            )?;
            ensure!(
                self.output.len() <= MAX_OUTPUT,
                "HTTP/2 control output limit exceeded"
            );
            pos += len + 9;
        }
        Ok(pos)
    }
    fn finish(
        &mut self,
        id: u32,
        now: Instant,
        stats: &mut Stats,
        hist: &mut Histogram<u64>,
    ) -> Result<()> {
        if let Some(s) = self.streams.remove(id) {
            if let Some(status) = s.status.filter(|_| s.length.is_none_or(|n| n == s.body)) {
                stats.completed += 1;
                stats.statuses[(status as usize / 100).min(5)] += 1;
                hist.record(now.duration_since(s.started).as_micros().max(1) as u64)?;
            } else {
                stats.errors += 1;
            }
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn complete_headers(
        &mut self,
        stream: u32,
        end: bool,
        block: &[u8],
        now: Instant,
        stats: &mut Stats,
        hist: &mut Histogram<u64>,
    ) -> Result<()> {
        let (status, length) = hpack::decode_response(block)?;
        if let Some(s) = self.streams.get_mut(stream) {
            // RFC 9110 sections 8.6 and 6.5.1 forbid Content-Length in
            // informational/204 responses and trailers. Decode the entire
            // block first so a compression error still fails the connection.
            // As in shb's response finalization (LICENSE-shb), do not sample
            // a malformed response or discard unrelated parallel requests.
            if length.is_some()
                && (s.status.is_some()
                    || status.is_some_and(|code| (100..200).contains(&code) || code == 204))
            {
                self.streams.remove(stream);
                stats.errors += 1;
                if self.output.len() + 13 <= MAX_OUTPUT {
                    self.frame(3, 0, stream, &1u32.to_be_bytes()); // PROTOCOL_ERROR
                } else {
                    self.goaway = true;
                }
                return Ok(());
            }
            match (s.status, status) {
                (None, Some(code)) if (100..200).contains(&code) => {
                    ensure!(code != 101 && !end, "invalid informational response")
                }
                (None, Some(code)) if (200..600).contains(&code) => {
                    s.status = Some(code);
                    s.length = if code == 304 { Some(0) } else { length };
                }
                (Some(_), None) => ensure!(end, "trailers must end the stream"),
                _ => bail!("invalid HTTP/2 response status or trailers"),
            }
        }
        if end {
            self.finish(stream, now, stats, hist)?;
        }
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn on_frame(
        &mut self,
        kind: u8,
        flags: u8,
        id: u32,
        payload: &[u8],
        now: Instant,
        stats: &mut Stats,
        hist: &mut Histogram<u64>,
    ) -> Result<()> {
        match kind {
            0 | 1 | 3 | 9 => ensure!(
                id != 0 && id & 1 == 1 && id < self.next,
                "frame on invalid or idle stream"
            ),
            4 | 6 | 7 => ensure!(id == 0, "connection frame on nonzero stream"),
            _ => {}
        }
        match kind {
            0 => {
                let body = unpad(payload, flags)?;
                if let Some(s) = self.streams.get_mut(id) {
                    ensure!(s.status.is_some(), "DATA before final response headers");
                    ensure!(
                        s.status != Some(204) && s.status != Some(304) || body.is_empty(),
                        "body on bodyless status"
                    );
                    s.body += body.len() as u64;
                    ensure!(
                        s.length.is_none_or(|n| s.body <= n),
                        "body exceeds content-length"
                    );
                    s.received += payload.len() as u32;
                    if s.received >= WINDOW / 2 {
                        let credit = std::mem::take(&mut s.received);
                        self.credit(id, credit);
                    }
                }
                self.received += payload.len() as u32;
                if self.received >= WINDOW / 2 {
                    let credit = std::mem::take(&mut self.received);
                    self.credit(0, credit);
                }
                if flags & 1 != 0 {
                    self.finish(id, now, stats, hist)?;
                }
            }
            1 => {
                let mut block = unpad(payload, flags)?;
                if flags & 32 != 0 {
                    ensure!(block.len() >= 5, "short HEADERS priority");
                    ensure!(
                        u32::from_be_bytes(block[..4].try_into().unwrap()) & 0x7fff_ffff != id,
                        "self dependency"
                    );
                    block = &block[5..];
                }
                if flags & 4 != 0 {
                    self.complete_headers(id, flags & 1 != 0, block, now, stats, hist)?;
                } else {
                    debug_assert!(self.headers.block.is_empty());
                    self.headers.extend(block)?;
                    self.headers.active = Some((id, flags & 1 != 0));
                }
            }
            9 => {
                let (stream, end) = self
                    .headers
                    .active
                    .take()
                    .ok_or_else(|| anyhow::anyhow!("unexpected CONTINUATION"))?;
                ensure!(stream == id, "CONTINUATION on wrong stream");
                self.headers.extend(payload)?;
                if flags & 4 != 0 {
                    let mut block = std::mem::take(&mut self.headers.block);
                    self.complete_headers(stream, end, &block, now, stats, hist)?;
                    // Keep one bounded buffer for subsequent fragmented blocks.
                    // A fatal decode error drops it; the worker discards Client.
                    block.clear();
                    self.headers.block = block;
                } else {
                    self.headers.active = Some((stream, end));
                }
            }
            3 => {
                ensure!(payload.len() == 4, "invalid RST_STREAM");
                if self.streams.remove(id).is_some() {
                    stats.errors += 1;
                }
            }
            4 => {
                if flags & 1 != 0 {
                    ensure!(
                        payload.is_empty() && !self.settings_ack,
                        "invalid SETTINGS ACK"
                    );
                    self.settings_ack = true;
                } else {
                    ensure!(payload.len().is_multiple_of(6), "invalid SETTINGS length");
                    for e in payload.as_chunks::<6>().0 {
                        let key = u16::from_be_bytes(e[..2].try_into().unwrap());
                        let value = u32::from_be_bytes(e[2..].try_into().unwrap());
                        match key {
                            1 if value < self.table_size => {
                                self.table_size = value;
                                self.table_update = Some(value);
                            }
                            2 => ensure!(value == 0, "server enabled push"),
                            3 => self.max_streams = value,
                            4 => ensure!(value <= 0x7fff_ffff, "invalid initial window"),
                            5 => ensure!(
                                (16384..=0xff_ffff).contains(&value),
                                "invalid maximum frame size"
                            ),
                            _ => {}
                        }
                    }
                    self.ready = true;
                    self.frame(4, 1, 0, &[]);
                }
            }
            5 => bail!("server push is disabled"),
            6 => {
                ensure!(payload.len() == 8, "invalid PING");
                if flags & 1 == 0 {
                    self.frame(6, 1, 0, payload);
                }
            }
            7 => {
                ensure!(payload.len() >= 8, "invalid GOAWAY");
                let last = u32::from_be_bytes(payload[..4].try_into().unwrap()) & 0x7fff_ffff;
                self.goaway = true;
                stats.errors += self.streams.remove_after(last) as u64;
            }
            8 => {
                ensure!(payload.len() == 4, "invalid WINDOW_UPDATE");
                ensure!(
                    u32::from_be_bytes(payload.try_into().unwrap()) & 0x7fff_ffff != 0,
                    "zero WINDOW_UPDATE"
                );
                // GET has no DATA; no send-side flow-control credit is used.
            }
            2 => {
                ensure!(id != 0 && payload.len() == 5, "invalid PRIORITY");
            }
            _ => {} // Extension frames are ignored outside header blocks.
        }
        Ok(())
    }
}
fn unpad(payload: &[u8], flags: u8) -> Result<&[u8]> {
    if flags & 8 == 0 {
        return Ok(payload);
    }
    let pad = *payload
        .first()
        .ok_or_else(|| anyhow::anyhow!("missing padding length"))? as usize;
    ensure!(pad < payload.len(), "invalid padding");
    Ok(&payload[1..payload.len() - pad])
}

#[cfg(test)]
mod tests;
