//! Software steering between queue owners. Channels carry owned packet copies;
//! UMEM and AF_XDP rings are never shared between threads.
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
        mpsc::{Receiver, SyncSender, TrySendError, sync_channel},
    },
};

const CAPACITY: usize = 4096;
const REUSABLE: usize = 64;
const MAX_REUSABLE_SIZE: usize = 1514;
const RETURN_BATCH: usize = 16;
const RETURN_CAPACITY: usize = REUSABLE / RETURN_BATCH;
pub const FIRST_PORT: usize = 1024;
pub const PORT_COUNT: usize = 65536 - FIRST_PORT;

// A credit follows a reusable allocation, including while it is in a data
// channel, an RX token, return staging, a return channel or the origin's pool.
// Dropping a worker or a full/disconnected return frees both allocation and
// credit. No allocation can remain retained without a credit.
#[derive(Debug)]
struct Origin {
    id: usize,
    live: Arc<AtomicUsize>,
}
impl Drop for Origin {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Relaxed);
    }
}

#[derive(Debug)]
pub struct Packet {
    bytes: Vec<u8>,
    origin: Option<Origin>,
}
impl Packet {
    pub fn local(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            origin: None,
        }
    }
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

struct Returns {
    packets: [Option<Packet>; RETURN_BATCH],
    len: usize,
}
impl Default for Returns {
    fn default() -> Self {
        Self {
            packets: std::array::from_fn(|_| None),
            len: 0,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Destination {
    Worker(usize),
    All,
    Local,
    Drop,
}

fn destination(packet: &[u8], source: Ipv4Addr, workers: usize) -> Destination {
    if packet.len() < 14 {
        return Destination::Drop;
    }
    match &packet[12..14] {
        [0x08, 0x06] => {
            // Ethernet/IPv4 ARP replies populate every stack's neighbor cache.
            // Only the receiving worker answers requests, avoiding N replies.
            if packet.len() >= 42
                && packet[14..22] == [0, 1, 8, 0, 6, 4, 0, 2]
                && packet[38..42] == source.octets()
            {
                Destination::All
            } else {
                Destination::Local
            }
        }
        [0x08, 0x00] => {
            if packet.len() < 34 || packet[14] >> 4 != 4 || packet[30..34] != source.octets() {
                return Destination::Drop;
            }
            let ihl = usize::from(packet[14] & 15) * 4;
            // Fragment reassembly is not enabled. Never interpret fragment payload as ports.
            if ihl < 20 || packet.len() < 14 + ihl + 4 || packet[20] & 0x3f != 0 || packet[21] != 0
            {
                return Destination::Drop;
            }
            if ![6, 17].contains(&packet[23]) {
                return Destination::Local;
            }
            let port = u16::from_be_bytes([packet[14 + ihl + 2], packet[14 + ihl + 3]]) as usize;
            if port < FIRST_PORT {
                Destination::Drop
            } else {
                Destination::Worker((port - FIRST_PORT) % workers)
            }
        }
        _ => Destination::Drop,
    }
}

pub struct Dispatch {
    id: usize,
    source: Ipv4Addr,
    senders: Vec<SyncSender<Packet>>,
    receiver: Receiver<Packet>,
    return_senders: Vec<SyncSender<Returns>>,
    returned: Receiver<Returns>,
    returning: Returns,
    return_to: usize,
    pool: Vec<Packet>,
    live: Arc<AtomicUsize>,
    pub forwarded: u64,
    pub dropped: u64,
}
impl Dispatch {
    pub fn group(workers: usize, source: Ipv4Addr) -> Vec<Self> {
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..workers).map(|_| sync_channel(CAPACITY)).unzip();
        let (return_senders, returned): (Vec<_>, Vec<_>) =
            (0..workers).map(|_| sync_channel(RETURN_CAPACITY)).unzip();
        receivers
            .into_iter()
            .zip(returned)
            .enumerate()
            .map(|(id, (receiver, returned))| Self {
                id,
                source,
                senders: senders.clone(),
                receiver,
                return_senders: return_senders.clone(),
                returned,
                returning: Returns::default(),
                return_to: id,
                pool: Vec::with_capacity(REUSABLE),
                live: Arc::new(AtomicUsize::new(0)),
                forwarded: 0,
                dropped: 0,
            })
            .collect()
    }
    fn copy_forwarded(&mut self, bytes: &[u8]) -> Packet {
        if bytes.len() > MAX_REUSABLE_SIZE {
            return Packet::local(bytes.to_vec());
        }
        if self.pool.is_empty() {
            self.reclaim_returns();
        }
        let mut packet = self.pool.pop().unwrap_or_else(|| {
            let origin = self
                .live
                .try_update(Relaxed, Relaxed, |live| {
                    (live < REUSABLE).then_some(live + 1)
                })
                .ok()
                .map(|_| Origin {
                    id: self.id,
                    live: Arc::clone(&self.live),
                });
            Packet {
                bytes: Vec::new(),
                origin,
            }
        });
        packet.bytes.clear();
        if packet.bytes.capacity() < bytes.len() {
            packet.bytes.reserve_exact(bytes.len());
        }
        packet.bytes.extend_from_slice(bytes);
        packet
    }
    fn send(&mut self, id: usize, bytes: &[u8]) {
        let packet = self.copy_forwarded(bytes);
        match self.senders[id].try_send(packet) {
            Ok(()) => self.forwarded += 1,
            Err(TrySendError::Full(packet) | TrySendError::Disconnected(packet)) => {
                self.dropped += 1;
                self.recycle(packet);
            }
        }
    }
    /// Return locally owned packets, or forward them without blocking the RX ring.
    pub fn route(&mut self, packet: &[u8]) -> Option<Packet> {
        match destination(packet, self.source, self.senders.len()) {
            Destination::Worker(id) if id != self.id => {
                self.send(id, packet);
                None
            }
            Destination::Drop => None,
            Destination::All => {
                for id in 0..self.senders.len() {
                    if id != self.id {
                        self.send(id, packet);
                    }
                }
                Some(Packet::local(packet.to_vec()))
            }
            _ => Some(Packet::local(packet.to_vec())),
        }
    }
    pub fn receive(&self) -> Option<Packet> {
        self.receiver.try_recv().ok()
    }

    pub fn recycle(&mut self, mut packet: Packet) {
        let Some(origin) = &packet.origin else { return };
        let id = origin.id;
        packet.bytes.clear();
        if id == self.id {
            debug_assert!(self.pool.len() < REUSABLE);
            self.pool.push(packet);
            return;
        }
        if self.returning.len != 0 && self.return_to != id {
            self.flush_returns();
        }
        self.return_to = id;
        self.returning.packets[self.returning.len] = Some(packet);
        self.returning.len += 1;
        if self.returning.len == RETURN_BATCH {
            self.flush_returns();
        }
    }

    fn flush_returns(&mut self) {
        if self.returning.len != 0 {
            // These packets have been consumed; failing to retain their buffers
            // is not a dropped packet and must not change the data-drop counter.
            let _ =
                self.return_senders[self.return_to].try_send(std::mem::take(&mut self.returning));
        }
    }

    pub fn service_returns(&mut self) {
        // Flush partial batches even when this worker has no incoming traffic.
        self.flush_returns();
    }

    fn reclaim_returns(&mut self) {
        // An empty local pool is the only reason to read the reverse channel.
        // Idle workers and workers serving local traffic need no return polling.
        // Bound the turn even if other workers refill the return channel.
        for _ in 0..RETURN_CAPACITY {
            let Ok(batch) = self.returned.try_recv() else {
                break;
            };
            for packet in batch.packets.into_iter().flatten() {
                debug_assert_eq!(packet.origin.as_ref().unwrap().id, self.id);
                self.recycle(packet);
            }
        }
    }
}
impl Drop for Dispatch {
    fn drop(&mut self) {
        self.flush_returns();
    }
}

#[cfg(test)]
mod recycle_tests;

#[cfg(test)]
mod tests {
    use super::*;
    const SOURCE: Ipv4Addr = Ipv4Addr::new(198, 18, 0, 1);
    fn tcp(port: u16) -> Vec<u8> {
        let mut p = vec![0; 54];
        p[12..14].copy_from_slice(&[8, 0]);
        p[14] = 0x45;
        p[23] = 6;
        p[30..34].copy_from_slice(&SOURCE.octets());
        p[36..38].copy_from_slice(&port.to_be_bytes());
        p
    }
    #[test]
    fn wrong_queue_reaches_owner_once() {
        let mut group = Dispatch::group(4, SOURCE);
        for port in 1024..=65535 {
            let owner = (port as usize - FIRST_PORT) % 4;
            let ingress = (owner + 1) % 4;
            let p = tcp(port);
            assert!(group[ingress].route(&p).is_none());
            assert_eq!(group[owner].receive().map(|p| p.bytes), Some(p));
            assert!(group[owner].receive().is_none());
        }
    }
    #[test]
    fn udp_uses_the_same_port_partition_as_tcp() {
        let mut group = Dispatch::group(4, SOURCE);
        for port in 1024..1032 {
            let owner = (port as usize - FIRST_PORT) % 4;
            let ingress = (owner + 1) % 4;
            let mut packet = tcp(port);
            packet[23] = 17;
            assert!(group[ingress].route(&packet).is_none());
            assert_eq!(group[owner].receive().map(|p| p.bytes), Some(packet));
        }
    }
    #[test]
    fn arp_reply_is_shared_but_request_has_one_responder() {
        let mut group = Dispatch::group(3, SOURCE);
        let mut p = vec![0; 42];
        p[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
        p[38..42].copy_from_slice(&SOURCE.octets());
        assert_eq!(group[0].route(&p).map(|p| p.bytes), Some(p.clone()));
        assert_eq!(group[1].receive().map(|p| p.bytes), Some(p.clone()));
        assert_eq!(group[2].receive().map(|p| p.bytes), Some(p.clone()));
        p[21] = 1;
        assert!(group[0].route(&p).is_some());
        assert!(group[1].receive().is_none());
        assert!(group[2].receive().is_none());
    }
    #[test]
    fn bounded_backpressure_and_invalid_frames() {
        let mut group = Dispatch::group(2, SOURCE);
        for _ in 0..=CAPACITY {
            group[0].route(&tcp(1025));
        }
        assert_eq!(group[0].forwarded, CAPACITY as u64);
        assert_eq!(group[0].dropped, 1);
        for len in 0..38 {
            assert_eq!(destination(&tcp(1024)[..len], SOURCE, 2), Destination::Drop);
        }
        let mut p = tcp(1024);
        p[21] = 1;
        assert_eq!(destination(&p, SOURCE, 2), Destination::Drop);
        p[21] = 0;
        p[20] = 0x20;
        assert_eq!(destination(&p, SOURCE, 2), Destination::Drop);
        p[20] = 0;
        p[30] = 127;
        assert_eq!(destination(&p, SOURCE, 2), Destination::Drop);
    }
}
