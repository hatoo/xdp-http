use anyhow::{Context, Result, anyhow, ensure};
use std::{
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::Instant,
};

/// A worker keeps polling its RX queue after finishing its own requests because
/// another worker may still need packets arriving on that queue.
pub struct Completion<'a> {
    remaining: &'a AtomicUsize,
    servicing: &'a AtomicUsize,
    stopped: &'a AtomicBool,
    marked: bool,
    finished: bool,
}
impl Completion<'_> {
    pub fn mark(&mut self) {
        if !self.marked {
            self.remaining.fetch_sub(1, Ordering::AcqRel);
            self.marked = true;
        }
    }
    pub fn all_done(&self) -> bool {
        self.remaining.load(Ordering::Acquire) == 0
    }

    fn finish_service(&mut self) {
        if !self.finished {
            self.servicing.fetch_sub(1, Ordering::AcqRel);
            self.finished = true;
        }
    }

    /// Call after the last device service, while its dispatch receiver is still
    /// alive. Request completion alone does not stop other workers' final RX
    /// service from forwarding packets. No worker may service again afterward.
    pub fn finish(&mut self) {
        self.mark();
        self.finish_service();
        while self.servicing.load(Ordering::Acquire) != 0 {
            std::thread::yield_now();
        }
    }
}
impl Drop for Completion<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.stopped.store(true, Ordering::Relaxed);
        }
        self.mark();
        // Error and panic paths must release final-service waiters as well.
        self.finish_service();
    }
}

pub fn allowed_cpus() -> Result<Vec<usize>> {
    // SAFETY: cpu_set_t is initialized before the kernel writes its fixed-size bitmap.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    ensure!(
        unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } == 0,
        "read CPU affinity: {}",
        std::io::Error::last_os_error()
    );
    Ok((0..libc::CPU_SETSIZE as usize)
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
        .collect())
}
fn pin(cpu: usize) -> Result<()> {
    ensure!(cpu < libc::CPU_SETSIZE as usize, "CPU index out of range");
    // SAFETY: valid CPU index and correctly sized bitmap; pid 0 means this thread only.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::CPU_SET(cpu, &mut set);
    }
    ensure!(
        unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) } == 0,
        "pin worker to CPU {cpu}: {}",
        std::io::Error::last_os_error()
    );
    Ok(())
}

/// Prepare resources before calling this function. All spawned threads receive
/// the same epoch. Channels cancel startup if any thread cannot be spawned.
pub fn run<T: Send, R: Send, F>(
    items: Vec<T>,
    cpus: &[usize],
    stopped: &AtomicBool,
    work: F,
) -> Result<Vec<R>>
where
    F: Fn(T, Instant, &mut Completion<'_>) -> Result<R> + Sync,
{
    let remaining = AtomicUsize::new(items.len());
    let servicing = AtomicUsize::new(items.len());
    std::thread::scope(|scope| {
        let mut starts = Vec::new();
        let mut handles = Vec::new();
        for (id, item) in items.into_iter().enumerate() {
            let (tx, rx) = mpsc::channel();
            let work = &work;
            let remaining = &remaining;
            let servicing = &servicing;
            let cpu = cpus.get(id).copied();
            let handle = std::thread::Builder::new()
                .name(format!("xdp-{id}"))
                .spawn_scoped(scope, move || {
                    let mut completion = Completion {
                        remaining,
                        servicing,
                        stopped,
                        marked: false,
                        finished: false,
                    };
                    let result = (|| {
                        if let Some(cpu) = cpu {
                            pin(cpu)?;
                        }
                        let epoch = rx.recv().context("worker startup cancelled")?;
                        work(item, epoch, &mut completion)
                    })();
                    if result.is_err() {
                        stopped.store(true, Ordering::Relaxed);
                    }
                    result.with_context(|| format!("worker {id}"))
                })
                .context("spawn worker")?;
            starts.push(tx);
            handles.push(handle);
        }
        let epoch = Instant::now();
        for tx in starts {
            let _ = tx.send(epoch);
        }
        let mut values = Vec::new();
        let mut error = None;
        for handle in handles {
            match handle
                .join()
                .unwrap_or_else(|_| Err(anyhow!("worker panicked")))
            {
                Ok(value) => values.push(value),
                Err(e) => {
                    if error.is_none() {
                        error = Some(e);
                    }
                }
            }
        }
        if let Some(error) = error {
            Err(error)
        } else {
            Ok(values)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{net::Ipv4Addr, time::Duration};

    #[test]
    fn final_service_keeps_dispatch_receiver_alive_after_requests_drain() {
        let source = Ipv4Addr::new(198, 18, 0, 1);
        let mut dispatchers = crate::dispatch::Dispatch::group(2, source);
        let mut sender = dispatchers.pop().unwrap();
        let receiver = dispatchers.pop().unwrap();
        let remaining = AtomicUsize::new(2);
        let servicing = AtomicUsize::new(2);
        let stopped = AtomicBool::new(false);
        let (returned_tx, returned_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let mut late = Completion {
                remaining: &remaining,
                servicing: &servicing,
                stopped: &stopped,
                marked: false,
                finished: false,
            };
            let early_remaining = &remaining;
            let early_servicing = &servicing;
            let early_stopped = &stopped;
            let early = scope.spawn(move || {
                let mut early = Completion {
                    remaining: early_remaining,
                    servicing: early_servicing,
                    stopped: early_stopped,
                    marked: false,
                    finished: false,
                };
                early.mark();
                early.finish();
                returned_tx.send(()).unwrap();
                // Exercise the same receiver lifetime as the actual workers:
                // device statistics and destruction happen after finish().
                receiver.receive()
            });
            late.mark();
            let deadline = Instant::now() + Duration::from_secs(5);
            while servicing.load(Ordering::Acquire) != 1 {
                assert!(
                    Instant::now() < deadline,
                    "early worker did not finish service"
                );
                std::thread::yield_now();
            }
            assert!(late.all_done());
            assert!(matches!(
                returned_rx.recv_timeout(Duration::from_millis(20)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ));
            // A final UDP packet arrives on the other worker's RX queue after
            // all requests completed. It must still reach the live receiver.
            let mut packet = vec![0; 42];
            packet[12..14].copy_from_slice(&[8, 0]);
            packet[14] = 0x45;
            packet[23] = 17;
            packet[30..34].copy_from_slice(&source.octets());
            packet[36..38].copy_from_slice(&1024u16.to_be_bytes());
            assert!(sender.route(packet.clone()).is_none());
            assert_eq!((sender.forwarded, sender.dropped), (1, 0));
            late.finish();
            late.finish(); // Publishing either phase twice is harmless.
            assert_eq!(early.join().unwrap(), Some(packet));
        });
        assert_eq!(remaining.load(Ordering::Acquire), 0);
        assert_eq!(servicing.load(Ordering::Acquire), 0);
    }

    #[test]
    fn final_service_error_or_panic_releases_waiters() {
        for panic in [false, true] {
            let stopped = AtomicBool::new(false);
            let result = run(vec![0, 1], &[], &stopped, |id, _, completion| {
                completion.mark();
                while !completion.all_done() {
                    std::thread::yield_now();
                }
                if id == 0 {
                    if panic {
                        panic!("injected final service panic");
                    }
                    anyhow::bail!("injected final service error");
                }
                completion.finish();
                assert!(stopped.load(Ordering::Relaxed));
                Ok(())
            });
            assert!(result.is_err());
            assert!(stopped.load(Ordering::Relaxed));
        }
    }

    #[test]
    fn workers_share_epoch_and_drain_together() {
        let stopped = AtomicBool::new(false);
        let values = run(vec![0, 1, 2, 3], &[], &stopped, |id, epoch, completion| {
            if id == 3 {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            completion.mark();
            while !completion.all_done() {
                std::thread::yield_now();
            }
            Ok((id, epoch))
        })
        .unwrap();
        assert!(values.iter().all(|v| v.1 == values[0].1));
        assert_eq!(
            values.iter().map(|v| v.0).collect::<Vec<_>>(),
            vec![0, 1, 2, 3]
        );
    }
    #[test]
    fn failure_cancels_peers_and_releases_drain_waiters() {
        let stopped = AtomicBool::new(false);
        let result = run(vec![0, 1], &[], &stopped, |id, _, completion| {
            if id == 0 {
                anyhow::bail!("injected failure");
            }
            while !stopped.load(Ordering::Relaxed) {
                std::thread::yield_now();
            }
            completion.mark();
            while !completion.all_done() {
                std::thread::yield_now();
            }
            Ok(())
        });
        assert!(result.is_err());
        assert!(stopped.load(Ordering::Relaxed));
    }
    #[test]
    fn cpu_affinity_is_applied_to_worker_only() {
        let original = allowed_cpus().unwrap();
        let stopped = AtomicBool::new(false);
        let values = run(vec![()], &[original[0]], &stopped, |_, _, _| allowed_cpus()).unwrap();
        assert_eq!(values, vec![vec![original[0]]]);
        assert_eq!(allowed_cpus().unwrap(), original);
    }
    #[test]
    fn affinity_failure_cancels_startup_without_deadlock() {
        let stopped = AtomicBool::new(false);
        let result = run(
            vec![()],
            &[libc::CPU_SETSIZE as usize],
            &stopped,
            |_, _, _| Ok(()),
        );
        assert!(result.is_err());
        assert!(stopped.load(Ordering::Relaxed));
    }
    #[test]
    fn panic_cancels_peers_without_deadlock() {
        let stopped = AtomicBool::new(false);
        let result = run(vec![0, 1], &[], &stopped, |id, _, completion| {
            if id == 0 {
                panic!("injected panic");
            }
            while !stopped.load(Ordering::Relaxed) {
                std::thread::yield_now();
            }
            completion.mark();
            while !completion.all_done() {
                std::thread::yield_now();
            }
            Ok(())
        });
        assert!(result.is_err());
    }
}
