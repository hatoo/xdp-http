//! Software steering between queue owners. Channels carry owned packet copies;
//! UMEM and AF_XDP rings are never shared between threads.
use std::{
    net::Ipv4Addr,
    sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel},
};

const CAPACITY: usize = 4096;
pub const FIRST_PORT: usize = 1024;
pub const PORT_COUNT: usize = 65536 - FIRST_PORT;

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
    senders: Vec<SyncSender<Vec<u8>>>,
    receiver: Receiver<Vec<u8>>,
    pub forwarded: u64,
    pub dropped: u64,
}
impl Dispatch {
    pub fn group(workers: usize, source: Ipv4Addr) -> Vec<Self> {
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..workers).map(|_| sync_channel(CAPACITY)).unzip();
        receivers
            .into_iter()
            .enumerate()
            .map(|(id, receiver)| Self {
                id,
                source,
                senders: senders.clone(),
                receiver,
                forwarded: 0,
                dropped: 0,
            })
            .collect()
    }
    fn send(&mut self, id: usize, packet: Vec<u8>) {
        match self.senders[id].try_send(packet) {
            Ok(()) => self.forwarded += 1,
            Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => self.dropped += 1,
        }
    }
    /// Return locally owned packets, or forward them without blocking the RX ring.
    pub fn route(&mut self, packet: Vec<u8>) -> Option<Vec<u8>> {
        match destination(&packet, self.source, self.senders.len()) {
            Destination::Worker(id) if id != self.id => {
                self.send(id, packet);
                None
            }
            Destination::Drop => None,
            Destination::All => {
                for id in 0..self.senders.len() {
                    if id != self.id {
                        self.send(id, packet.clone());
                    }
                }
                Some(packet)
            }
            _ => Some(packet),
        }
    }
    pub fn receive(&self) -> Option<Vec<u8>> {
        self.receiver.try_recv().ok()
    }
}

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
            assert!(group[ingress].route(p.clone()).is_none());
            assert_eq!(group[owner].receive(), Some(p));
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
            assert!(group[ingress].route(packet.clone()).is_none());
            assert_eq!(group[owner].receive(), Some(packet));
        }
    }
    #[test]
    fn arp_reply_is_shared_but_request_has_one_responder() {
        let mut group = Dispatch::group(3, SOURCE);
        let mut p = vec![0; 42];
        p[12..22].copy_from_slice(&[8, 6, 0, 1, 8, 0, 6, 4, 0, 2]);
        p[38..42].copy_from_slice(&SOURCE.octets());
        assert_eq!(group[0].route(p.clone()), Some(p.clone()));
        assert_eq!(group[1].receive(), Some(p.clone()));
        assert_eq!(group[2].receive(), Some(p.clone()));
        p[21] = 1;
        assert!(group[0].route(p).is_some());
        assert!(group[1].receive().is_none());
        assert!(group[2].receive().is_none());
    }
    #[test]
    fn bounded_backpressure_and_invalid_frames() {
        let mut group = Dispatch::group(2, SOURCE);
        for _ in 0..=CAPACITY {
            group[0].route(tcp(1025));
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
