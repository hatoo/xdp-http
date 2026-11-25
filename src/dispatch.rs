//! Software steering between queue owners. Channels carry owned packet copies;
//! UMEM and AF_XDP rings are never shared between threads.
use std::{
    collections::VecDeque,
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc::{Receiver, SyncSender, TrySendError, sync_channel},
    },
};

const CAPACITY: usize = 4096;
pub const BATCH: usize = 64;
const CLOSED: usize = 1 << (usize::BITS - 1);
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

// Packet capacity is independent of channel message capacity. Residual packets in
// the receiver are still charged. Closing retires the whole budget atomically;
// in-flight reservations can neither reopen it nor underflow it on send failure.
struct Budget(AtomicUsize);
impl Budget {
    fn reserve(&self, wanted: usize) -> usize {
        let mut used = self.0.load(Ordering::Relaxed);
        loop {
            if used >= CAPACITY {
                return 0;
            }
            let count = wanted.min(CAPACITY - used);
            match self.0.compare_exchange_weak(
                used,
                used + count,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return count,
                Err(current) => used = current,
            }
        }
    }
    fn refund(&self, count: usize) {
        let mut used = self.0.load(Ordering::Relaxed);
        while used != CLOSED {
            match self.0.compare_exchange_weak(
                used,
                used - count,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(current) => used = current,
            }
        }
    }
}

// Singletons retain the original owned Vec without an additional allocation.
enum Batch {
    One(Vec<u8>),
    Many(Vec<Vec<u8>>),
}

pub struct Dispatch {
    id: usize,
    source: Ipv4Addr,
    senders: Vec<SyncSender<Batch>>,
    budgets: Vec<Arc<Budget>>,
    receiver: Receiver<Batch>,
    outgoing: Vec<Vec<Vec<u8>>>,
    touched: Vec<usize>,
    turn_packets: usize,
    pending: std::vec::IntoIter<Vec<u8>>,
    pub forwarded: u64,
    pub dropped: u64,
}
impl Dispatch {
    pub fn group(workers: usize, source: Ipv4Addr) -> Vec<Self> {
        let (senders, receivers): (Vec<_>, Vec<_>) =
            (0..workers).map(|_| sync_channel(CAPACITY)).unzip();
        let budgets: Vec<_> = (0..workers)
            .map(|_| Arc::new(Budget(AtomicUsize::new(0))))
            .collect();
        receivers
            .into_iter()
            .enumerate()
            .map(|(id, receiver)| Self {
                id,
                source,
                senders: senders.clone(),
                budgets: budgets.clone(),
                receiver,
                outgoing: (0..workers).map(|_| Vec::new()).collect(),
                touched: Vec::with_capacity(workers),
                turn_packets: 0,
                pending: Vec::new().into_iter(),
                forwarded: 0,
                dropped: 0,
            })
            .collect()
    }
    fn send(&mut self, id: usize, packet: Vec<u8>) {
        if self.outgoing[id].is_empty() {
            self.touched.push(id);
        }
        self.outgoing[id].push(packet);
    }
    /// Publish this RX turn without waiting for a destination to make room.
    pub fn flush(&mut self) {
        for id in self.touched.drain(..) {
            let packets = &mut self.outgoing[id];
            let count = packets.len();
            let admitted = self.budgets[id].reserve(count);
            self.dropped += (count - admitted) as u64;
            if admitted == 0 {
                packets.clear();
                continue;
            }
            let batch = if admitted == 1 {
                Batch::One(packets.remove(0))
            } else {
                let mut batch = Vec::with_capacity(admitted);
                batch.extend(packets.drain(..admitted));
                Batch::Many(batch)
            };
            // Retain the bounded staging allocation; the published vector is
            // sized for the admitted packets, including on partial admission.
            packets.clear();
            match self.senders[id].try_send(batch) {
                Ok(()) => self.forwarded += admitted as u64,
                Err(TrySendError::Full(_) | TrySendError::Disconnected(_)) => {
                    self.budgets[id].refund(admitted);
                    self.dropped += admitted as u64;
                }
            }
        }
        self.turn_packets = 0;
    }
    /// Return locally owned packets, or stage copies until the RX turn ends.
    /// The automatic limit also bounds staging for callers other than XdpDevice.
    pub fn route(&mut self, packet: Vec<u8>) -> Option<Vec<u8>> {
        if self.turn_packets == BATCH {
            self.flush();
        }
        self.turn_packets += 1;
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
    /// Consume at most `limit` packets. Unconsumed batch tails keep their credits.
    pub fn receive(&mut self, limit: usize, output: &mut VecDeque<Vec<u8>>) {
        let mut count = 0;
        while count < limit {
            if let Some(packet) = self.pending.next() {
                output.push_back(packet);
                count += 1;
            } else {
                // Release the exhausted allocation, including on an empty queue.
                self.pending = Vec::new().into_iter();
                match self.receiver.try_recv() {
                    Ok(Batch::One(packet)) => {
                        output.push_back(packet);
                        count += 1;
                    }
                    Ok(Batch::Many(packets)) => self.pending = packets.into_iter(),
                    Err(_) => break,
                }
            }
        }
        if count != 0 {
            // Only this receiver closes its budget; it cannot be closed here.
            self.budgets[self.id].0.fetch_sub(count, Ordering::Relaxed);
        }
    }
}
impl Drop for Dispatch {
    fn drop(&mut self) {
        // Channel and pending packet owners are dropped with self. Retiring the
        // budget first prevents senders reserving new credits during teardown.
        self.budgets[self.id].0.store(CLOSED, Ordering::Relaxed);
    }
}

#[cfg(test)]
#[path = "dispatch/tests.rs"]
mod tests;
