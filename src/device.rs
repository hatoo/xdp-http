//! One UMEM, one queue, one owner. RX and TX frame pools never overlap.
use anyhow::{Context, Result};
use smoltcp::{
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    time::Instant,
};
use std::{collections::VecDeque, io::Write, os::fd::AsRawFd};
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

    /// Opt-in, terminal-only observation. Borrow the live socket without touching
    /// any ring or frame; unsupported or short kernel results remain unknown.
    pub fn report_loss_diagnostics(&self, worker: usize, queue: u32) {
        if std::env::var_os("XDP_HTTP_LOSS_DIAGNOSTICS").is_some() {
            let snapshot = SocketStatistics::read(self.rx.fd().as_raw_fd());
            eprintln!(
                "XDP_LOSS_DIAGNOSTICS {{\"worker\":{worker},\"queue\":{queue},\"socket\":{snapshot},\"free_tx\":{},\"pending_tx\":{},\"refill\":{},\"packets\":{}}}",
                self.free_tx.len(),
                self.pending_tx.len(),
                self.refill.len(),
                self.packets.len()
            );
        }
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

struct SocketStatistics {
    values: [Option<u64>; 6],
    returned_bytes: Option<libc::socklen_t>,
    errno: Option<i32>,
}

impl SocketStatistics {
    fn read(fd: std::os::fd::RawFd) -> Self {
        // SAFETY: every field of the UAPI structure is an integer.
        let mut raw: libc::xdp_statistics = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of_val(&raw) as libc::socklen_t;
        // SAFETY: fd is borrowed, raw/len are valid writable buffers. No socket
        // ownership or UMEM/ring state is changed by this getsockopt.
        let result = unsafe {
            libc::getsockopt(
                fd,
                libc::SOL_XDP,
                libc::XDP_STATISTICS,
                (&mut raw as *mut libc::xdp_statistics).cast(),
                &mut len,
            )
        };
        let errno = (result != 0).then(|| {
            std::io::Error::last_os_error()
                .raw_os_error()
                .unwrap_or(libc::EIO)
        });
        Self::decode(raw, len, errno)
    }

    fn decode(raw: libc::xdp_statistics, len: libc::socklen_t, errno: Option<i32>) -> Self {
        let fields = [
            (
                std::mem::offset_of!(libc::xdp_statistics, rx_dropped),
                raw.rx_dropped,
            ),
            (
                std::mem::offset_of!(libc::xdp_statistics, rx_invalid_descs),
                raw.rx_invalid_descs,
            ),
            (
                std::mem::offset_of!(libc::xdp_statistics, tx_invalid_descs),
                raw.tx_invalid_descs,
            ),
            (
                std::mem::offset_of!(libc::xdp_statistics, rx_ring_full),
                raw.rx_ring_full,
            ),
            (
                std::mem::offset_of!(libc::xdp_statistics, rx_fill_ring_empty_descs),
                raw.rx_fill_ring_empty_descs,
            ),
            (
                std::mem::offset_of!(libc::xdp_statistics, tx_ring_empty_descs),
                raw.tx_ring_empty_descs,
            ),
        ];
        Self {
            values: fields.map(|(offset, value)| {
                (errno.is_none() && offset + std::mem::size_of::<u64>() <= len as usize)
                    .then_some(value)
            }),
            returned_bytes: errno.is_none().then_some(len),
            errno,
        }
    }
}

impl std::fmt::Display for SocketStatistics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fn value<T: std::fmt::Display>(v: Option<T>) -> String {
            v.map_or_else(|| "null".into(), |v| v.to_string())
        }
        write!(
            f,
            "{{\"returned_bytes\":{},\"errno\":{}",
            value(self.returned_bytes),
            value(self.errno)
        )?;
        for (name, counter) in [
            "rx_dropped",
            "rx_invalid_descs",
            "tx_invalid_descs",
            "rx_ring_full",
            "rx_fill_ring_empty_descs",
            "tx_ring_empty_descs",
        ]
        .into_iter()
        .zip(self.values)
        {
            write!(f, ",\"{name}\":{}", value(counter))?;
        }
        write!(f, "}}")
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

#[cfg(test)]
mod statistics_tests {
    use super::*;

    fn raw() -> libc::xdp_statistics {
        libc::xdp_statistics {
            rx_dropped: 11,
            rx_invalid_descs: 22,
            tx_invalid_descs: 33,
            rx_ring_full: 44,
            rx_fill_ring_empty_descs: 55,
            tx_ring_empty_descs: 66,
        }
    }

    #[test]
    fn full_and_legacy_kernel_results_preserve_available_fields() {
        let full = SocketStatistics::decode(raw(), 48, None);
        assert_eq!(
            full.values,
            [Some(11), Some(22), Some(33), Some(44), Some(55), Some(66)]
        );
        let old = SocketStatistics::decode(raw(), 24, None);
        assert_eq!(old.values, [Some(11), Some(22), Some(33), None, None, None]);
        let json: serde_json::Value = serde_json::from_str(&old.to_string()).unwrap();
        assert_eq!(json["rx_dropped"], 11);
        assert!(json["rx_ring_full"].is_null());
        assert_eq!(json["returned_bytes"], 24);
        assert!(json["errno"].is_null());
    }

    #[test]
    fn short_or_partial_fields_are_never_reported_as_zero() {
        for len in 0..=48 {
            let snapshot = SocketStatistics::decode(raw(), len, None);
            for (i, value) in snapshot.values.iter().enumerate() {
                assert_eq!(
                    *value,
                    (len as usize >= (i + 1) * 8).then_some((i as u64 + 1) * 11)
                );
            }
        }
    }

    #[test]
    fn failed_syscall_has_no_valid_length_or_counters() {
        for errno in [libc::EBADF, libc::ENOPROTOOPT, libc::EOPNOTSUPP] {
            let snapshot = SocketStatistics::decode(raw(), 48, Some(errno));
            assert_eq!(snapshot.values, [None; 6]);
            let json: serde_json::Value = serde_json::from_str(&snapshot.to_string()).unwrap();
            assert_eq!(json["errno"], errno);
            assert!(json["returned_bytes"].is_null());
            assert!(json["rx_dropped"].is_null());
        }
        let failed = SocketStatistics::read(-1);
        assert_eq!(failed.errno, Some(libc::EBADF));
        assert_eq!(failed.values, [None; 6]);
    }
}
