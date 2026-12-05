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
            packets: VecDeque::new(),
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

    /// Every TX frame has returned through the completion ring. Pending and
    /// kernel-owned frames remain unavailable until service consumes completion.
    pub fn tx_idle(&self) -> bool {
        self.free_tx.len() == FRAMES / 2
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
                let bytes = unsafe { self.umem.data(frame) }.contents().to_vec();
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

pub struct Rx(Vec<u8>);
impl RxToken for Rx {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, f: F) -> R {
        f(&self.0)
    }
}
pub struct Tx<'a>(&'a mut XdpDevice);
impl TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut frame = self.0.free_tx.pop().expect("token reserves a free frame");
        let mut packet = [0u8; 1514];
        let result = f(&mut packet[..len]);
        // SAFETY: frame was exclusively removed from free_tx and is not submitted.
        unsafe { self.0.umem.data_mut(&mut frame) }
            .cursor()
            .write_all(&packet[..len])
            .expect("MTU fits UMEM frame");
        self.0.pending_tx.push_back(frame);
        result
    }
}
impl Device for XdpDevice {
    type RxToken<'a> = Rx;
    type TxToken<'a> = Tx<'a>;
    fn receive(&mut self, _: Instant) -> Option<(Rx, Tx<'_>)> {
        if self.free_tx.is_empty() {
            return None;
        }
        self.packets.pop_front().map(|p| (Rx(p), Tx(self)))
    }
    fn transmit(&mut self, _: Instant) -> Option<Tx<'_>> {
        if self.free_tx.is_empty() {
            None
        } else {
            Some(Tx(self))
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
