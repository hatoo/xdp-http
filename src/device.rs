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

enum Packet {
    // Owned RX descriptor, not eligible for refill until the token is dropped.
    Local(FrameDesc),
    Forwarded(Vec<u8>),
}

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
    packets: VecDeque<Packet>,
    dispatch: Option<crate::dispatch::Dispatch>,
}

impl XdpDevice {
    pub fn new(interface: &str, queue: u32, native: bool, zero_copy: bool) -> Result<Self> {
        let (umem, mut frames) =
            Umem::new(UmemConfig::default(), (FRAMES as u32).try_into()?, false)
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
            packets: VecDeque::with_capacity(BATCH),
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
            // SAFETY: consumed RX descriptors belong to our UMEM. Local frames
            // stay owned by packets/Rx until the callback has finished; only
            // forwarded or discarded frames can be refilled here.
            let n = unsafe { self.rx.consume(&mut self.scratch) };
            for frame in &self.scratch[..n] {
                let bytes = unsafe { self.umem.data(frame) }.contents();
                let local = self.dispatch.as_mut().is_none_or(|d| d.route(bytes));
                if local {
                    self.packets.push_back(Packet::Local(*frame));
                } else {
                    self.refill.push(*frame);
                }
            }
        }
        // Bound each turn so channel traffic cannot starve ring recycling.
        if let Some(dispatch) = &self.dispatch {
            for _ in self.packets.len()..BATCH {
                if let Some(packet) = dispatch.receive() {
                    self.packets.push_back(Packet::Forwarded(packet));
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
    queued: QueuedRx<'a>,
    umem: &'a Umem,
}

// Keep the packet in the queue while its token exists, so returning a token
// moves only references rather than the descriptor or owned-packet metadata.
struct QueuedRx<'a> {
    packets: &'a mut VecDeque<Packet>,
    refill: &'a mut Vec<FrameDesc>,
}
impl Rx<'_> {
    fn bytes(&self) -> &[u8] {
        match self
            .queued
            .packets
            .front()
            .expect("token reserves a packet")
        {
            Packet::Local(frame) => {
                // SAFETY: the exclusively borrowed queue owns this RX frame;
                // QueuedRx::drop retires it after the last access to this slice.
                unsafe { self.umem.data(frame) }.contents()
            }
            Packet::Forwarded(bytes) => bytes,
        }
    }
}
impl RxToken for Rx<'_> {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(self.bytes())
    }
}
impl Drop for QueuedRx<'_> {
    fn drop(&mut self) {
        // Includes unused tokens and callback unwinding. The exclusive refill
        // and queue borrows prevent submission or removal while bytes are live.
        if let Some(Packet::Local(frame)) = self.packets.pop_front() {
            self.refill.push(frame);
        }
    }
}
pub struct Tx<'a> {
    umem: &'a Umem,
    free: &'a mut Vec<FrameDesc>,
    pending: &'a mut VecDeque<FrameDesc>,
}
impl TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut packet = [0u8; 1514];
        let result = f(&mut packet[..len]);
        // Reserve after the callback so unwinding cannot lose a free TX frame.
        let mut frame = self.free.pop().expect("token reserves a free frame");
        // SAFETY: frame was exclusively removed from free_tx and is not submitted.
        // RX frames come from the other half of UMEM, so an RX callback can hold
        // its slice while using this token to construct a response.
        unsafe { self.umem.data_mut(&mut frame) }
            .cursor()
            .write_all(&packet[..len])
            .expect("MTU fits UMEM frame");
        self.pending.push_back(frame);
        result
    }
}
impl Device for XdpDevice {
    type RxToken<'a> = Rx<'a>;
    type TxToken<'a> = Tx<'a>;
    fn receive(&mut self, _: Instant) -> Option<(Rx<'_>, Tx<'_>)> {
        if self.free_tx.is_empty() || self.packets.is_empty() {
            return None;
        }
        Some((
            Rx {
                queued: QueuedRx {
                    packets: &mut self.packets,
                    refill: &mut self.refill,
                },
                umem: &self.umem,
            },
            Tx {
                umem: &self.umem,
                free: &mut self.free_tx,
                pending: &mut self.pending_tx,
            },
        ))
    }
    fn transmit(&mut self, _: Instant) -> Option<Tx<'_>> {
        if self.free_tx.is_empty() {
            None
        } else {
            Some(Tx {
                umem: &self.umem,
                free: &mut self.free_tx,
                pending: &mut self.pending_tx,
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
