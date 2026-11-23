//! Owned packet copies, independent of the UMEM frame that is immediately refilled.
//! At most one RX batch is retained per worker. Forwarded buffers migrate to the
//! consuming worker; asymmetric forwarding can still require fresh allocations.
use super::BATCH;

pub(super) struct PacketPool {
    buffers: Vec<Vec<u8>>,
    max_capacity: usize,
}

impl PacketPool {
    pub(super) fn new(max_capacity: usize) -> Self {
        Self {
            buffers: Vec::with_capacity(BATCH),
            max_capacity,
        }
    }

    pub(super) fn copy_packet(&mut self, bytes: &[u8]) -> Vec<u8> {
        let mut packet = self.buffers.pop().unwrap_or_default();
        // Recycled buffers are empty. Exact growth avoids doubling capacity past
        // the UMEM data limit, and keeps forwarded allocations sized to demand.
        if packet.capacity() < bytes.len() {
            packet.reserve_exact(bytes.len());
        }
        packet.extend_from_slice(bytes);
        packet
    }

    pub(super) fn recycle(&mut self, mut packet: Vec<u8>) {
        if self.buffers.len() < BATCH && packet.capacity() <= self.max_capacity {
            packet.clear();
            self.buffers.push(packet);
        }
    }
}
