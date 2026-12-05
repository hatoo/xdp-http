pub mod proto;
pub mod qpack;

use crate::{
    Stats,
    quic::conn::{Connection, Event, LocalParamsInput},
};
use anyhow::{Result, bail, ensure};
use hdrhistogram::Histogram;
use std::{
    collections::BTreeMap,
    sync::Arc,
    time::{Duration, Instant},
};
struct Request {
    start: Instant,
    sent: usize,
    stopped: bool,
    response: proto::ResponseReader,
}
pub struct Client {
    quic: Connection,
    requests: BTreeMap<u64, Request>,
    uni: BTreeMap<u64, proto::UniReader>,
    init: Vec<(Option<u64>, Vec<u8>, usize)>,
    goaway: Option<u64>,
    last_progress: Instant,
    pub pending: Vec<u8>,
}
impl Client {
    pub fn new(tls: Arc<rustls::ClientConfig>, name: &str, timeout: Duration) -> Result<Self> {
        let quic = Connection::connect(
            tls,
            name,
            LocalParamsInput {
                initial_max_data: 4 << 20,
                initial_max_stream_data: 1 << 20,
                initial_max_streams_uni: 16,
                max_idle_timeout_ms: timeout.as_millis() as u64 * 3,
                handshake_timeout_ms: timeout.as_millis() as u64,
            },
        )?;
        Ok(Self {
            quic,
            requests: BTreeMap::new(),
            uni: BTreeMap::new(),
            init: vec![
                (None, proto::control_stream_prelude(), 0),
                (None, vec![2], 0),
                (None, vec![3], 0),
            ],
            goaway: None,
            last_progress: Instant::now(),
            pending: Vec::with_capacity(1200),
        })
    }
    pub fn active(&self) -> usize {
        self.requests.len()
    }
    pub fn fail(&mut self, stats: &mut Stats) {
        stats.errors += self.requests.len() as u64;
        self.requests.clear();
    }
    pub fn receive(&mut self, bytes: &mut [u8], now: Instant) -> Result<()> {
        self.quic.handle_datagram(now, bytes)
    }
    #[allow(clippy::too_many_arguments)]
    pub fn poll(
        &mut self,
        now: Instant,
        sending: bool,
        request: &[u8],
        parallel: usize,
        timeout: Duration,
        stats: &mut Stats,
        histogram: &mut Histogram<u64>,
    ) -> Result<bool> {
        if self.quic.poll_timeout().is_some_and(|t| t <= now) {
            self.quic.handle_timeout(now);
        }
        let mut finished = Vec::new();
        while let Some(event) = self.quic.poll_event() {
            match event {
                Event::Connected => {
                    ensure!(self.quic.alpn() == Some(b"h3"), "peer did not negotiate h3");
                    self.last_progress = now;
                }
                Event::Lost(reason) => bail!("QUIC connection lost: {reason}"),
                Event::Readable(id) | Event::Opened(id) => {
                    if let Some(r) = self.requests.get_mut(&id) {
                        self.quic.consume(id, |data| {
                            stats.bytes += data.len() as u64;
                            r.response.feed(data)
                        })?;
                    } else if id & 3 == 3 {
                        let r = self.uni.entry(id).or_default();
                        self.quic.consume(id, |data| {
                            stats.bytes += data.len() as u64;
                            r.feed(data)
                        })?;
                        if let Some(last) = r.goaway {
                            self.goaway = Some(self.goaway.map_or(last, |old| old.min(last)));
                        }
                    }
                }
                Event::Stopped(id) => {
                    if let Some(r) = self.requests.get_mut(&id) {
                        r.stopped = true;
                    }
                }
                Event::Finished { id, .. } if id & 3 == 3 => {
                    self.uni.entry(id).or_default().closed = true;
                }
                Event::Finished { id, reset } => finished.push((id, reset)),
            }
        }
        let mut kinds = std::collections::BTreeSet::new();
        for reader in self.uni.values() {
            if reader.critical() {
                if reader.closed {
                    self.quic
                        .close(proto::H3_CLOSED_CRITICAL_STREAM, b"critical stream closed");
                    // An unsent application datagram must not hide the close.
                    self.pending.clear();
                    bail!("peer closed a critical HTTP/3 stream");
                }
                ensure!(
                    kinds.insert(reader.kind()),
                    "duplicate critical HTTP/3 stream"
                );
            }
        }
        // Handle GOAWAY before completing any streams from the same datagram.
        if let Some(last) = self.goaway {
            let ids: Vec<_> = self.requests.range(last..).map(|(&id, _)| id).collect();
            for id in ids {
                self.requests.remove(&id);
                stats.errors += 1;
                self.quic.retire(id, proto::H3_REQUEST_CANCELLED);
            }
        }
        for (id, reset) in finished {
            if let Some(r) = self.requests.remove(&id) {
                if reset.is_none() && r.response.complete() {
                    stats.completed += 1;
                    stats.statuses[(r.response.status() as usize / 100).min(5)] += 1;
                    histogram.record(now.duration_since(r.start).as_micros().max(1) as u64)?;
                } else {
                    stats.errors += 1;
                }
                self.quic.retire(id, proto::H3_REQUEST_CANCELLED);
                self.last_progress = now;
            }
        }
        let expired: Vec<_> = self
            .requests
            .iter()
            .filter(|(_, r)| now.duration_since(r.start) >= timeout)
            .map(|(&id, _)| id)
            .collect();
        for id in expired {
            self.requests.remove(&id);
            stats.errors += 1;
            stats.timeouts += 1;
            self.quic.retire(id, proto::H3_REQUEST_CANCELLED);
            self.last_progress = now;
        }
        if self.goaway.is_some() && self.active() == 0 {
            return Ok(false);
        }
        if self.quic.connected() {
            for (id, bytes, sent) in &mut self.init {
                if id.is_none() {
                    *id = self.quic.open_uni();
                }
                if let Some(id) = *id {
                    *sent += self.quic.write(id, &bytes[*sent..]);
                }
            }
            let ready = self
                .init
                .iter()
                .all(|(_, bytes, sent)| *sent == bytes.len());
            if sending && ready && self.goaway.is_none() {
                while self.requests.len() < parallel {
                    let Some((id, sent)) = self.quic.send_oneshot(request) else {
                        break;
                    };
                    self.requests.insert(
                        id,
                        Request {
                            start: now,
                            sent,
                            stopped: false,
                            response: proto::ResponseReader::default(),
                        },
                    );
                    stats.started += 1;
                    self.last_progress = now;
                }
            }
            for (&id, r) in &mut self.requests {
                if !r.stopped && r.sent < request.len() {
                    r.sent += self.quic.write(id, &request[r.sent..]);
                    if r.sent == request.len() {
                        self.quic.finish(id);
                    }
                }
            }
        }
        ensure!(
            !sending || self.active() > 0 || now.duration_since(self.last_progress) < timeout,
            "HTTP/3 connection made no progress"
        );
        Ok(true)
    }
    pub fn transmit(&mut self, now: Instant) -> Result<()> {
        if self.pending.is_empty() {
            self.quic.poll_transmit(now, &mut self.pending, None)?;
        }
        Ok(())
    }
    pub fn close(&mut self) {
        self.quic.close(proto::H3_NO_ERROR, b"benchmark complete");
        if self.quic.has_pending_close() {
            // A buffered application packet must not hide the new close.
            self.pending.clear();
        }
    }
}

pub fn run_worker(
    worker: crate::Worker,
    args: &crate::Args,
    stopped: &std::sync::atomic::AtomicBool,
    epoch: Instant,
    completion: &mut crate::parallel::Completion<'_>,
) -> Result<crate::Report> {
    use smoltcp::{
        socket::udp,
        wire::{IpAddress, IpEndpoint},
    };
    use std::sync::atomic::Ordering;
    let crate::Worker {
        id,
        mut device,
        mut iface,
        mut sockets,
        mut connections,
        source,
    } = worker;
    let tls = crate::tls::config(b"h3", args.insecure)?;
    let authority = args
        .host
        .clone()
        .unwrap_or_else(|| format!("{}:{}", args.target, args.port));
    let name = args
        .server_name
        .clone()
        .unwrap_or_else(|| authority.split(':').next().unwrap().to_owned());
    let request = proto::request_bytes(
        &qpack::encode_request("GET", "https", &authority, &args.path, &[], 0),
        b"",
    );
    let timeout = Duration::from_secs(args.timeout);
    let duration = Duration::from_secs(args.duration);
    let remote = IpEndpoint::new(IpAddress::Ipv4(args.target), args.port);
    let mut clients: Vec<Option<Client>> = (0..connections.len()).map(|_| None).collect();
    let mut stats = Stats::default();
    let mut histogram = Histogram::<u64>::new(3)?;
    let mut ports = crate::Ports::new(id, args.threads as usize);
    let mut logged = false;
    eprintln!(
        "worker {id}: HTTP/3 {} -> {remote}; {} connections; {} streams/connection",
        args.source,
        connections.len(),
        args.parallel
    );
    loop {
        device.service()?;
        iface.poll(crate::net_time(epoch), &mut device, &mut sockets);
        let now = Instant::now();
        let elapsed = now.duration_since(epoch);
        let sending = elapsed < duration && !stopped.load(Ordering::Relaxed);
        for (c, slot) in connections.iter_mut().zip(&mut clients) {
            let socket = sockets.get_mut::<udp::Socket>(c.handle);
            if slot.is_none()
                && sending
                && let Some(port) = ports.acquire(elapsed)
            {
                socket
                    .bind((source.address(), port))
                    .map_err(|e| anyhow::anyhow!("bind UDP: {e:?}"))?;
                c.port = Some(port);
                *slot = Some(Client::new(tls.clone(), &name, timeout)?);
            }
            let Some(client) = slot.as_mut() else {
                continue;
            };
            let result = (|| -> Result<bool> {
                while socket.can_recv() {
                    let (bytes, metadata) = socket
                        .recv()
                        .map_err(|e| anyhow::anyhow!("UDP receive: {e:?}"))?;
                    if metadata.endpoint == remote {
                        // QUIC decrypts packets in place. smoltcp owns the borrowed
                        // datagram, so keep the decryptable copy worker-local.
                        client.receive(&mut bytes.to_vec(), now)?;
                    }
                }
                if !client.poll(
                    now,
                    sending,
                    &request,
                    args.parallel as usize,
                    timeout,
                    &mut stats,
                    &mut histogram,
                )? {
                    return Ok(false);
                }
                // Keep a datagram if the UDP ring is full: poll_transmit already
                // accounted it as sent, so polling again would lose that packet.
                for _ in 0..32 {
                    if !socket.can_send() {
                        break;
                    }
                    client.transmit(now)?;
                    if client.pending.is_empty() {
                        break;
                    }
                    match socket.send_slice(&client.pending, remote) {
                        Ok(()) => client.pending.clear(),
                        Err(udp::SendError::BufferFull) => break,
                        Err(e) => bail!("UDP send: {e:?}"),
                    }
                }
                Ok(true)
            })();
            if !matches!(result, Ok(true)) {
                if matches!(result, Ok(false)) {
                    // GOAWAY has drained every accepted response. Retiring the
                    // socket without a close leaves the peer holding the old
                    // connection until its idle timeout on every reconnect.
                    client.close();
                }
                if let Err(ref e) = result {
                    if client.active() == 0 {
                        stats.connect_errors += 1;
                    }
                    if !logged {
                        eprintln!("worker {id}: {e:#}");
                        logged = true;
                    }
                }
                // Best effort: send a queued protocol close before dropping the
                // UDP socket. Polling the interface drains its TX queue; merely
                // enqueueing then closing the socket would discard the close.
                if client.quic.has_pending_close() {
                    client.pending.clear();
                    if client.transmit(now).is_ok() && !client.pending.is_empty() {
                        let _ = socket.send_slice(&client.pending, remote);
                    }
                    iface.poll(crate::net_time(epoch), &mut device, &mut sockets);
                }
                client.fail(&mut stats);
                sockets.get_mut::<udp::Socket>(c.handle).close();
                if let Some(port) = c.port.take() {
                    ports.release(port, elapsed);
                }
                *slot = None;
            }
        }
        device.service()?;
        if !sending
            && clients
                .iter()
                .all(|c| c.as_ref().is_none_or(|c| c.active() == 0))
        {
            completion.mark();
        }
        if completion.all_done() {
            break;
        }
        std::hint::spin_loop();
    }
    // One smoltcp poll emits at most one datagram per UDP socket. Drain the
    // existing queue to make room, then drain the closes and TX completions.
    // Bound local flushing; no peer response or close acknowledgement is needed.
    let deadline = Instant::now() + Duration::from_secs(1);
    let service = |device: &mut crate::device::XdpDevice| {
        device.service()?;
        Ok(device.tx_idle())
    };
    flush_udp(
        &mut iface,
        &mut device,
        &mut sockets,
        epoch,
        deadline,
        service,
    )?;
    for (c, client) in connections.iter().zip(&mut clients) {
        if let Some(client) = client {
            client.close();
            client.transmit(Instant::now())?;
            let socket = sockets.get_mut::<udp::Socket>(c.handle);
            if !client.pending.is_empty() {
                socket
                    .send_slice(&client.pending, remote)
                    .map_err(|e| anyhow::anyhow!("UDP final close: {e:?}"))?;
                client.pending.clear();
            }
        }
    }
    flush_udp(
        &mut iface,
        &mut device,
        &mut sockets,
        epoch,
        deadline,
        service,
    )?;
    completion.finish();
    device.report_loss_diagnostics(id, args.queue + id as u32);
    let (forwarded, dropped) = device.dispatch_stats();
    Ok(crate::Report {
        stats,
        histogram,
        elapsed: epoch.elapsed().as_secs_f64(),
        forwarded,
        dropped,
    })
}

/// Flush only local UDP and device queues, preserving device ownership until
/// completion. The callback services the device and reports whether TX is idle.
fn flush_udp<D: smoltcp::phy::Device>(
    iface: &mut smoltcp::iface::Interface,
    device: &mut D,
    sockets: &mut smoltcp::iface::SocketSet<'_>,
    epoch: Instant,
    deadline: Instant,
    mut service: impl FnMut(&mut D) -> Result<bool>,
) -> Result<()> {
    loop {
        service(device)?;
        iface.poll(crate::net_time(epoch), device, sockets);
        let idle = service(device)?;
        let queued = sockets.iter().any(
            |(_, socket)| matches!(socket, smoltcp::socket::Socket::Udp(s) if s.send_queue() != 0),
        );
        if !queued && idle {
            return Ok(());
        }
        ensure!(
            Instant::now() < deadline,
            "HTTP/3 final UDP flush timed out"
        );
        std::thread::yield_now();
    }
}

#[cfg(test)]
mod tests;
