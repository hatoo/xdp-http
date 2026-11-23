//! One UMEM, one queue, one owner. RX and TX frame pools never overlap.
use anyhow::{Context, Result};
use smoltcp::{
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    time::Instant,
};
use std::{collections::VecDeque, io::Write};
use xsk_rs::{
    CompQueue, FillQueue, FrameDesc, RxQueue, Socket, TxQueue, Umem,
    config::{BindFlags, SocketConfig, UmemConfig, XdpFlags},
};

const BATCH: usize = 64;
const FRAMES: usize = 4096;

mod rx_pool;
use rx_pool::PacketPool;

pub struct XdpDevice {
    tx: TxQueue,
    rx: RxQueue,
    fill: FillQueue,
    completion: CompQueue,
    umem: Umem,
    free_tx: Vec<FrameDesc>,
    pending_tx: VecDeque<FrameDesc>,
    refill: Vec<FrameDesc>,
    scratch: [FrameDesc; BATCH],
    packets: VecDeque<Vec<u8>>,
    packet_pool: PacketPool,
    dispatch: Option<crate::dispatch::Dispatch>,
}

impl XdpDevice {
    pub fn new(interface: &str, queue: u32, native: bool, zero_copy: bool) -> Result<Self> {
        let umem_config = UmemConfig::default();
        let packet_capacity = umem_config.mtu() as usize;
        let (umem, mut frames) = Umem::new(umem_config, (FRAMES as u32).try_into()?, false)
            .context("allocate UMEM (check privileges and memlock limit)")?;
        let flags = if native {
            XdpFlags::XDP_FLAGS_DRV_MODE
        } else {
            XdpFlags::XDP_FLAGS_SKB_MODE
        };
        let bind = if zero_copy {
            BindFlags::XDP_ZEROCOPY
        } else {
            BindFlags::XDP_COPY
        };
        let config = SocketConfig::builder()
            .xdp_flags(flags | XdpFlags::XDP_FLAGS_UPDATE_IF_NOEXIST)
            .bind_flags(bind | BindFlags::XDP_USE_NEED_WAKEUP)
            .build();
        // SAFETY: this is the only socket using this newly allocated UMEM.
        let (tx, rx, queues) = unsafe { Socket::new(config, &umem, &interface.parse()?, queue) }
            .context("bind AF_XDP socket and attach XDP program")?;
        let (fill, completion) = queues.context("missing UMEM rings")?;
        let free_tx = frames.split_off(FRAMES / 2);
        let mut device = Self {
            tx,
            rx,
            fill,
            completion,
            umem,
            free_tx,
            pending_tx: VecDeque::new(),
            refill: frames,
            scratch: [FrameDesc::default(); BATCH],
            packets: VecDeque::new(),
            packet_pool: PacketPool::new(packet_capacity),
            dispatch: None,
        };
        device.service()?;
        Ok(device)
    }

    pub fn set_dispatch(&mut self, dispatch: crate::dispatch::Dispatch) {
        self.dispatch = Some(dispatch);
    }

    pub fn dispatch_stats(&self) -> (u64, u64) {
        self.dispatch
            .as_ref()
            .map_or((0, 0), |d| (d.forwarded, d.dropped))
    }

    pub fn service(&mut self) -> Result<()> {
        // SAFETY: scratch only receives descriptors from our UMEM. Only completed
        // TX frames return to free_tx; submitted frames are not accessed meanwhile.
        let n = unsafe { self.completion.consume(&mut self.scratch) };
        self.free_tx.extend_from_slice(&self.scratch[..n]);
        while let Some(frame) = self.pending_tx.front() {
            // SAFETY: pending_tx owns this frame, and it is not in another ring.
            if unsafe { self.tx.produce_one(frame) } == 0 {
                break;
            }
            self.pending_tx.pop_front();
        }
        if self.tx.needs_wakeup() {
            self.tx.wakeup()?;
        }
        if self.packets.is_empty() {
            // SAFETY: consumed RX descriptors belong to our UMEM; copy before refill.
            let n = unsafe { self.rx.consume(&mut self.scratch) };
            for frame in &self.scratch[..n] {
                let bytes = self
                    .packet_pool
                    .copy_packet(unsafe { self.umem.data(frame) }.contents());
                if let Some(dispatch) = &mut self.dispatch {
                    if let Some(bytes) = dispatch.route(bytes) {
                        self.packets.push_back(bytes);
                    }
                } else {
                    self.packets.push_back(bytes);
                }
                self.refill.push(*frame);
            }
        }
        // Bound each turn so channel traffic cannot starve ring recycling.
        if let Some(dispatch) = &self.dispatch {
            for _ in self.packets.len()..BATCH {
                if let Some(packet) = dispatch.receive() {
                    self.packets.push_back(packet);
                } else {
                    break;
                }
            }
        }
        // SAFETY: refill contains only never-submitted or consumed RX frames.
        let n = unsafe { self.fill.produce(&self.refill) };
        self.refill.drain(..n);
        if self.fill.needs_wakeup() {
            self.fill.wakeup(self.rx.fd_mut(), 0)?;
        }
        Ok(())
    }
}

pub struct Rx<'a> {
    packet: Vec<u8>,
    pool: &'a mut PacketPool,
}
impl RxToken for Rx<'_> {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(&self.packet)
    }
}
impl Drop for Rx<'_> {
    fn drop(&mut self) {
        // Also recycle tokens discarded without consume, or during unwinding.
        self.pool.recycle(std::mem::take(&mut self.packet));
    }
}
pub struct Tx<'a> {
    umem: &'a Umem,
    free_tx: &'a mut Vec<FrameDesc>,
    pending_tx: &'a mut VecDeque<FrameDesc>,
}
impl TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut frame = self.free_tx.pop().expect("token reserves a free frame");
        let mut packet = [0u8; 1514];
        let result = f(&mut packet[..len]);
        // SAFETY: frame was exclusively removed from free_tx and is not submitted.
        unsafe { self.umem.data_mut(&mut frame) }
            .cursor()
            .write_all(&packet[..len])
            .expect("MTU fits UMEM frame");
        self.pending_tx.push_back(frame);
        result
    }
}
impl Device for XdpDevice {
    type RxToken<'a> = Rx<'a>;
    type TxToken<'a> = Tx<'a>;
    fn receive(&mut self, _: Instant) -> Option<(Rx<'_>, Tx<'_>)> {
        if self.free_tx.is_empty() {
            return None;
        }
        let packet = self.packets.pop_front()?;
        Some((
            Rx {
                packet,
                pool: &mut self.packet_pool,
            },
            Tx {
                umem: &self.umem,
                free_tx: &mut self.free_tx,
                pending_tx: &mut self.pending_tx,
            },
        ))
    }
    fn transmit(&mut self, _: Instant) -> Option<Tx<'_>> {
        if self.free_tx.is_empty() {
            None
        } else {
            Some(Tx {
                umem: &self.umem,
                free_tx: &mut self.free_tx,
                pending_tx: &mut self.pending_tx,
            })
        }
    }
    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = Medium::Ethernet;
        caps.max_transmission_unit = 1514;
        caps.max_burst_size = Some(BATCH);
        caps
    }
}

#[cfg(test)]
mod tests;
