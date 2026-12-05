mod device;
mod dispatch;
mod http;
mod http2;
mod http3;
mod huffman;
mod parallel;
mod quic;
mod tls;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use hdrhistogram::Histogram;
use smoltcp::{
    iface::{Config, Interface, SocketHandle, SocketSet},
    socket::{tcp, udp},
    time::Instant as NetInstant,
    wire::{EthernetAddress, IpAddress, IpCidr},
};
use std::{
    net::Ipv4Addr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
// Enables the sandbox-friendly libxdp build features selected in Cargo.toml.
use libxdp_sys as _;

#[derive(Parser, Debug)]
#[command(group(clap::ArgGroup::new("multiplexed").args(["http2", "http3"])))]
#[command(
    version,
    about = "HTTP/1.1, HTTP/2 and HTTP/3 load generator over AF_XDP + smoltcp (Linux, IPv4)"
)]
struct Args {
    #[arg(long)]
    interface: String,
    /// IPv4 CIDR owned exclusively by smoltcp; do not assign it to Linux
    #[arg(long)]
    source: String,
    /// Destination IPv4 address (DNS is not performed)
    #[arg(long)]
    target: Ipv4Addr,
    #[arg(long, default_value = "80", default_value_if("http3", "true", "443"))]
    port: u16,
    #[arg(long)]
    gateway: Option<Ipv4Addr>,
    /// HTTP Host header, defaults to target:port
    #[arg(long)]
    host: Option<String>,
    #[arg(long, default_value = "/")]
    path: String,
    #[arg(short, long, default_value_t = 64, value_parser = clap::value_parser!(u16).range(1..=32000))]
    connections: u16,
    #[arg(short, long, default_value_t = 10, value_parser = clap::value_parser!(u64).range(1..=86400))]
    duration: u64,
    #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u64).range(1..=3600))]
    timeout: u64,
    #[arg(long, default_value_t = 0)]
    queue: u32,
    /// Number of workers; each owns one RX queue starting at --queue
    #[arg(short = 't', long, default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..=64))]
    threads: u16,
    /// Pin workers to these CPU IDs, in worker order (e.g. 2,4,6,8)
    #[arg(long, value_delimiter = ',')]
    cpus: Vec<usize>,
    /// Use native driver XDP instead of generic/SKB mode
    #[arg(long)]
    native: bool,
    #[arg(long, requires = "native")]
    zero_copy: bool,
    #[arg(long, conflicts_with_all = ["http2", "http3"])]
    no_keepalive: bool,
    /// Use cleartext HTTP/2 prior knowledge (h2c), without HTTP/1.1 upgrade
    #[arg(long)]
    http2: bool,
    /// Use HTTP/3 over QUIC v1 (UDP + TLS 1.3)
    #[arg(long, conflicts_with = "http2")]
    http3: bool,
    /// Skip certificate chain/name verification for an HTTP/3 test server
    #[arg(long, requires = "http3")]
    insecure: bool,
    /// TLS server name; defaults to --host without its port, or --target
    #[arg(long, requires = "http3")]
    server_name: Option<String>,
    /// Maximum concurrent HTTP/2 or HTTP/3 streams per connection
    #[arg(short = 'p', long, requires = "multiplexed", default_value_t = 32, value_parser = clap::value_parser!(u16).range(1..=4096))]
    parallel: u16,
}
struct Connection {
    handle: SocketHandle,
    port: Option<u16>,
    connected_at: Instant,
    started: Option<Instant>,
    sent: usize,
    response: http::Response,
}
#[derive(Default, Debug)]
struct Stats {
    started: u64,
    completed: u64,
    errors: u64,
    connect_errors: u64,
    timeouts: u64,
    bytes: u64,
    statuses: [u64; 6],
}
// Avoid tuple reuse for 60 seconds after closing, including failed handshakes.
struct Ports {
    available: Vec<Duration>,
    next: usize,
    worker: usize,
    workers: usize,
}
impl Ports {
    fn new(worker: usize, workers: usize) -> Self {
        Self {
            available: vec![Duration::ZERO; (dispatch::PORT_COUNT - worker).div_ceil(workers)],
            next: 0,
            worker,
            workers,
        }
    }
    fn acquire(&mut self, now: Duration) -> Option<u16> {
        for _ in 0..self.available.len() {
            let i = self.next;
            self.next = (i + 1) % self.available.len();
            if self.available[i] <= now {
                self.available[i] = Duration::MAX;
                return Some((dispatch::FIRST_PORT + self.worker + i * self.workers) as u16);
            }
        }
        None
    }
    fn release(&mut self, port: u16, now: Duration) {
        self.available[(port as usize - dispatch::FIRST_PORT - self.worker) / self.workers] =
            now + Duration::from_secs(60);
    }
}
fn reset(c: &mut Connection, socket: &mut tcp::Socket, ports: &mut Ports, elapsed: Duration) {
    socket.abort();
    if let Some(port) = c.port.take() {
        ports.release(port, elapsed);
    }
    c.started = None;
    c.sent = 0;
    c.response = http::Response::default();
}
fn net_time(start: Instant) -> NetInstant {
    NetInstant::from_micros(start.elapsed().as_micros() as i64)
}

fn interface_info(name: &str) -> Result<(EthernetAddress, i32)> {
    use std::os::fd::AsRawFd;
    ensure!(
        !name.is_empty() && name.len() < libc::IFNAMSIZ && !name.contains('\0'),
        "invalid interface name"
    );
    let socket = std::net::UdpSocket::bind("0.0.0.0:0")?;
    // SAFETY: ifreq is a C POD structure; a zeroed union is valid storage for ioctl.
    let mut req: libc::ifreq = unsafe { std::mem::zeroed() };
    for (dst, src) in req.ifr_name.iter_mut().zip(name.bytes()) {
        *dst = src as libc::c_char;
    }
    // SAFETY: fd is live and req points to writable, correctly sized ifreq storage.
    ensure!(
        unsafe { libc::ioctl(socket.as_raw_fd(), libc::SIOCGIFHWADDR, &mut req) } == 0,
        "read interface MAC: {}",
        std::io::Error::last_os_error()
    );
    // SAFETY: successful SIOCGIFHWADDR initialized this union field.
    let addr = unsafe { req.ifr_ifru.ifru_hwaddr };
    ensure!(
        addr.sa_family == libc::ARPHRD_ETHER,
        "interface must be Ethernet"
    );
    let mac = EthernetAddress(std::array::from_fn(|i| addr.sa_data[i] as u8));
    // SAFETY: same valid fd and storage; SIOCGIFMTU initializes ifru_mtu.
    ensure!(
        unsafe { libc::ioctl(socket.as_raw_fd(), libc::SIOCGIFMTU, &mut req) } == 0,
        "read interface MTU: {}",
        std::io::Error::last_os_error()
    );
    Ok((mac, unsafe { req.ifr_ifru.ifru_mtu }))
}

fn main() -> Result<()> {
    run(Args::parse())
}
fn run(args: Args) -> Result<()> {
    let cidr: IpCidr = args
        .source
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid --source IPv4 CIDR"))?;
    let IpCidr::Ipv4(source) = cidr;
    ensure!(
        !source.address().is_unspecified()
            && !source.address().is_multicast()
            && !source.address().is_broadcast(),
        "source must be unicast IPv4"
    );
    ensure!(
        !args.target.is_unspecified() && !args.target.is_multicast() && !args.target.is_broadcast(),
        "target must be unicast IPv4"
    );
    ensure!(args.port != 0, "port must be nonzero");
    ensure!(
        args.path.starts_with('/') && args.path.bytes().all(|b| b.is_ascii_graphic()),
        "path must start with / and contain only visible ASCII (percent-encode it)"
    );
    let host = args
        .host
        .clone()
        .unwrap_or_else(|| format!("{}:{}", args.target, args.port));
    ensure!(
        !host.is_empty() && host.bytes().all(|b| b.is_ascii_graphic()),
        "invalid Host header"
    );
    ensure!(
        host.len() + args.path.len() <= 16384,
        "request is too large"
    );
    validate_workers(&args)?;
    let (mac, mtu) = interface_info(&args.interface)?;
    ensure!(mtu >= 1500, "interface MTU must be at least 1500");
    let request = format!("GET {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: xdp-http/0.1\r\nAccept: */*\r\nConnection: {}\r\n\r\n", args.path, host, if args.no_keepalive { "close" } else { "keep-alive" }).into_bytes();
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = stopped.clone();
    ctrlc::set_handler(move || flag.store(true, Ordering::Relaxed))?;
    ensure!(
        source.contains_addr(&args.target) || args.gateway.is_some(),
        "off-subnet target requires --gateway"
    );
    let dispatchers = if args.threads > 1 {
        dispatch::Dispatch::group(args.threads as usize, source.address())
            .into_iter()
            .map(Some)
            .collect()
    } else {
        vec![None]
    };
    // Serialize libxdp attachment and initialize every socket before traffic starts.
    let mut workers = Vec::new();
    for (id, dispatcher) in dispatchers.into_iter().enumerate() {
        workers.push(
            Worker::new(&args, id, cidr, mac, dispatcher).with_context(|| {
                format!(
                    "initialize worker {id}, RX queue {} (check NIC queue count)",
                    args.queue + id as u32
                )
            })?,
        );
    }
    let reports = parallel::run(
        workers,
        &args.cpus,
        &stopped,
        |worker, epoch, completion| worker.run(&args, &request, &stopped, epoch, completion),
    )?;
    write_report(&mut std::io::stdout().lock(), &reports)
}

fn write_report(output: &mut impl std::io::Write, reports: &[Report]) -> Result<()> {
    let mut stats = Stats::default();
    let mut histogram = Histogram::<u64>::new(3)?;
    let mut total = 0.0_f64;
    let mut forwarded = 0;
    let mut dropped = 0;
    // Validate each worker before merging: missing and extra samples in different
    // workers must not cancel out. Do this before emitting a usable report.
    for (id, report) in reports.iter().enumerate() {
        ensure!(
            report.histogram.len() == report.stats.completed,
            "worker {id}: latency samples {} do not match completed responses {}",
            report.histogram.len(),
            report.stats.completed
        );
        stats.merge(&report.stats);
        histogram.add(&report.histogram)?;
        total = total.max(report.elapsed);
        forwarded += report.forwarded;
        dropped += report.dropped;
    }
    ensure!(
        histogram.len() == stats.completed,
        "merged latency samples {} do not match completed responses {}",
        histogram.len(),
        stats.completed
    );
    for (id, report) in reports.iter().enumerate() {
        eprintln!(
            "worker {id}: completed={} errors={} connect_errors={}",
            report.stats.completed, report.stats.errors, report.stats.connect_errors
        );
        writeln!(
            output,
            "worker_{id}_started: {}\nworker_{id}_completed: {}\nworker_{id}_latency_samples: {}",
            report.stats.started,
            report.stats.completed,
            report.histogram.len()
        )?;
    }
    writeln!(
        output,
        "threads: {}\nforwarded_packets: {forwarded}\ndispatch_drops: {dropped}",
        reports.len()
    )?;
    writeln!(
        output,
        "elapsed_seconds: {total:.3}\nstarted: {}\ncompleted: {}\nrequest_errors: {}\nconnect_errors: {}\ntimeouts: {}\nresponse_bytes: {}\nrps: {:.2}",
        stats.started,
        stats.completed,
        stats.errors,
        stats.connect_errors,
        stats.timeouts,
        stats.bytes,
        stats.completed as f64 / total
    )?;
    writeln!(
        output,
        "status_2xx: {}\nstatus_3xx: {}\nstatus_4xx: {}\nstatus_5xx: {}",
        stats.statuses[2], stats.statuses[3], stats.statuses[4], stats.statuses[5]
    )?;
    writeln!(
        output,
        "latency_samples: {}\nlatency_us: mean={:.1} p50={} p95={} p99={} max={}",
        histogram.len(),
        histogram.mean(),
        histogram.value_at_quantile(0.50),
        histogram.value_at_quantile(0.95),
        histogram.value_at_quantile(0.99),
        histogram.max()
    )?;
    ensure!(
        stats.completed > 0,
        "no HTTP responses completed; check queue steering, routing, ARP, and target"
    );
    Ok(())
}

#[cfg(test)]
mod report_tests;

fn connection_count(total: u16, workers: u16, id: usize) -> usize {
    (total / workers) as usize + usize::from(id < (total % workers) as usize)
}
fn validate_workers(args: &Args) -> Result<()> {
    ensure!(
        args.threads <= args.connections,
        "--threads must not exceed --connections"
    );
    ensure!(
        args.queue
            .checked_add(u32::from(args.threads) - 1)
            .is_some(),
        "RX queue range overflows"
    );
    ensure!(
        args.cpus.is_empty() || args.cpus.len() == args.threads as usize,
        "--cpus must contain exactly one CPU per worker"
    );
    if !args.cpus.is_empty() {
        let allowed = parallel::allowed_cpus()?;
        let mut seen = std::collections::HashSet::new();
        for cpu in &args.cpus {
            ensure!(
                allowed.contains(cpu),
                "CPU {cpu} is outside the process affinity mask"
            );
            ensure!(seen.insert(cpu), "duplicate CPU {cpu} in --cpus");
        }
    }
    Ok(())
}
impl Stats {
    fn merge(&mut self, other: &Self) {
        self.started += other.started;
        self.completed += other.completed;
        self.errors += other.errors;
        self.connect_errors += other.connect_errors;
        self.timeouts += other.timeouts;
        self.bytes += other.bytes;
        for (sum, value) in self.statuses.iter_mut().zip(other.statuses) {
            *sum += value;
        }
    }
}
struct Report {
    stats: Stats,
    histogram: Histogram<u64>,
    elapsed: f64,
    forwarded: u64,
    dropped: u64,
}
struct Worker {
    id: usize,
    device: device::XdpDevice,
    iface: Interface,
    sockets: SocketSet<'static>,
    connections: Vec<Connection>,
    source: smoltcp::wire::Ipv4Cidr,
}
impl Worker {
    fn new(
        args: &Args,
        id: usize,
        cidr: IpCidr,
        mac: EthernetAddress,
        dispatch: Option<dispatch::Dispatch>,
    ) -> Result<Self> {
        let IpCidr::Ipv4(source) = cidr;
        let mut device = device::XdpDevice::new(
            &args.interface,
            args.queue + id as u32,
            args.native,
            args.zero_copy,
        )?;
        if let Some(dispatch) = dispatch {
            device.set_dispatch(dispatch);
        }
        let epoch = Instant::now();
        let mut config = Config::new(mac.into());
        let mut seed = [0u8; 8];
        use std::io::Read;
        std::fs::File::open("/dev/urandom")?.read_exact(&mut seed)?;
        config.random_seed = u64::from_ne_bytes(seed);
        let mut iface = Interface::new(config, &mut device, NetInstant::from_micros(0));
        iface.update_ip_addrs(|addrs| {
            addrs.push(cidr).unwrap();
        });
        if let Some(gateway) = args.gateway {
            iface
                .routes_mut()
                .add_default_ipv4_route(gateway)
                .map_err(|_| anyhow::anyhow!("route table full"))?;
        }
        let mut sockets = SocketSet::new(vec![]);
        let mut connections = Vec::new();
        for _ in 0..connection_count(args.connections, args.threads, id) {
            let handle = if args.http3 {
                sockets.add(udp::Socket::new(
                    udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 64], vec![0; 65536]),
                    udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 64], vec![0; 65536]),
                ))
            } else {
                let mut socket = tcp::Socket::new(
                    tcp::SocketBuffer::new(vec![0; 65536]),
                    tcp::SocketBuffer::new(vec![0; 16384]),
                );
                socket.set_nagle_enabled(false);
                sockets.add(socket)
            };
            connections.push(Connection {
                handle,
                port: None,
                connected_at: epoch,
                started: None,
                sent: 0,
                response: http::Response::default(),
            });
        }

        Ok(Self {
            id,
            device,
            iface,
            sockets,
            connections,
            source,
        })
    }
    fn run(
        self,
        args: &Args,
        request: &[u8],
        stopped: &AtomicBool,
        epoch: Instant,
        completion: &mut parallel::Completion<'_>,
    ) -> Result<Report> {
        if args.http3 {
            return http3::run_worker(self, args, stopped, epoch, completion);
        }
        let Self {
            id,
            mut device,
            mut iface,
            mut sockets,
            mut connections,
            source,
        } = self;
        let mut stats = Stats::default();
        let mut histogram = Histogram::<u64>::new(3)?;
        let mut ports = Ports::new(id, args.threads as usize);
        let mut h2: Vec<Option<http2::Client>> = (0..connections.len()).map(|_| None).collect();
        let authority = args
            .host
            .clone()
            .unwrap_or_else(|| format!("{}:{}", args.target, args.port));
        let h2_request =
            http2::hpack::encode_request("GET", "http", &authority, &args.path, &[], 0);
        let mut reported_h2_error = false;
        let timeout = Duration::from_secs(args.timeout);
        let duration = Duration::from_secs(args.duration);
        eprintln!(
            "{} -> {}:{}; {} connections; {}s; queue {}",
            args.source,
            args.target,
            args.port,
            connections.len(),
            args.duration,
            args.queue + id as u32
        );
        loop {
            device.service()?;
            iface.poll(net_time(epoch), &mut device, &mut sockets);
            let now = Instant::now();
            let elapsed = now.duration_since(epoch);
            let sending = elapsed < duration && !stopped.load(Ordering::Relaxed);
            for (index, c) in connections.iter_mut().enumerate() {
                let socket = sockets.get_mut::<tcp::Socket>(c.handle);
                if args.http2 {
                    if h2[index].is_none() && socket.state() == tcp::State::Established {
                        h2[index] = Some(http2::Client::new());
                    }
                    if let Some(client) = &mut h2[index] {
                        let mut failed = false;
                        while socket.can_recv() {
                            let parsed = socket
                                .recv(|data| {
                                    stats.bytes += data.len() as u64;
                                    (
                                        data.len(),
                                        client.feed(data, now, &mut stats, &mut histogram),
                                    )
                                })
                                .context("receive HTTP/2 TCP bytes")?;
                            if let Err(error) = parsed {
                                if !reported_h2_error {
                                    eprintln!("worker {id}: HTTP/2 connection error: {error:#}");
                                    reported_h2_error = true;
                                }
                                failed = true;
                                break;
                            }
                        }
                        client.expire(now, timeout, &mut stats);
                        let closed = !socket.may_recv() || !socket.may_send();
                        let idle_timeout =
                            client.active() == 0 && now.duration_since(c.connected_at) >= timeout;
                        if failed
                            || closed
                            || idle_timeout
                            || (client.retired() && client.active() == 0)
                        {
                            if !client.ready() || idle_timeout {
                                stats.connect_errors += 1;
                            }
                            client.fail(&mut stats);
                            h2[index] = None;
                            reset(c, socket, &mut ports, elapsed);
                            continue;
                        }
                        if sending {
                            client.start(&h2_request, args.parallel as usize, now, &mut stats);
                        }
                        if client.active() > 0 {
                            c.connected_at = now;
                        }
                        if socket.can_send() && !client.output().is_empty() {
                            let n = socket
                                .send_slice(client.output())
                                .map_err(|e| anyhow::anyhow!("HTTP/2 TCP send: {e:?}"))?;
                            client.consume(n);
                        }
                    } else if c.port.is_some()
                        && (socket.state() == tcp::State::Closed
                            || now.duration_since(c.connected_at) >= timeout)
                    {
                        stats.connect_errors += 1;
                        reset(c, socket, &mut ports, elapsed);
                        continue;
                    }
                    if sending
                        && c.port.is_none()
                        && let Some(port) = ports.acquire(elapsed)
                    {
                        socket
                            .connect(
                                iface.context(),
                                (IpAddress::Ipv4(args.target), args.port),
                                (source.address(), port),
                            )
                            .map_err(|e| anyhow::anyhow!("TCP connect: {e:?}"))?;
                        c.port = Some(port);
                        c.connected_at = now;
                    }
                    continue;
                }
                if let Some(started) = c.started {
                    let mut failed = false;
                    while socket.can_recv() {
                        let parsed = socket
                            .recv(|data| {
                                stats.bytes += data.len() as u64;
                                (data.len(), c.response.feed(data))
                            })
                            .context("receive TCP bytes")?;
                        if parsed.is_err() {
                            failed = true;
                            break;
                        }
                    }
                    if !failed && !socket.may_recv() && !c.response.done() {
                        // Only a FIN (CloseWait) can delimit a body. RST is a failure.
                        failed =
                            socket.state() != tcp::State::CloseWait || c.response.eof().is_err();
                    }
                    if !failed && c.response.done() {
                        stats.completed += 1;
                        stats.statuses[(c.response.status as usize / 100).min(5)] += 1;
                        histogram.record(now.duration_since(started).as_micros().max(1) as u64)?;
                        let close = c.response.close
                            || args.no_keepalive
                            || !socket.may_send()
                            || !socket.may_recv();
                        c.started = None;
                        c.sent = 0;
                        c.response = http::Response::default();
                        if close {
                            reset(c, socket, &mut ports, elapsed);
                            continue;
                        }
                    } else if failed || now.duration_since(started) >= timeout {
                        stats.errors += 1;
                        if !failed {
                            stats.timeouts += 1;
                        }
                        reset(c, socket, &mut ports, elapsed);
                        continue;
                    }
                }
                if c.started.is_none()
                    && c.port.is_some()
                    && socket.state() != tcp::State::Established
                    && (socket.state() == tcp::State::Closed
                        || now.duration_since(c.connected_at) >= timeout)
                {
                    stats.connect_errors += 1;
                    reset(c, socket, &mut ports, elapsed);
                    continue;
                }
                if sending
                    && c.port.is_none()
                    && let Some(port) = ports.acquire(elapsed)
                {
                    socket
                        .connect(
                            iface.context(),
                            (IpAddress::Ipv4(args.target), args.port),
                            (source.address(), port),
                        )
                        .map_err(|e| anyhow::anyhow!("TCP connect: {e:?}"))?;
                    c.port = Some(port);
                    c.connected_at = now;
                }
                if sending && c.started.is_none() && socket.can_send() {
                    c.started = Some(now);
                    stats.started += 1;
                }
                if c.started.is_some() && c.sent < request.len() && socket.can_send() {
                    c.sent += socket
                        .send_slice(&request[c.sent..])
                        .map_err(|e| anyhow::anyhow!("TCP send: {e:?}"))?;
                }
            }
            device.service()?;
            if !sending
                && connections.iter().all(|c| c.started.is_none())
                && h2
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
        let total = epoch.elapsed().as_secs_f64();
        for c in &mut connections {
            sockets.get_mut::<tcp::Socket>(c.handle).abort();
        }
        iface.poll(net_time(epoch), &mut device, &mut sockets);
        device.service()?;

        completion.finish();
        device.report_loss_diagnostics(id, args.queue + id as u32);

        let (forwarded, dropped) = device.dispatch_stats();
        Ok(Report {
            stats,
            histogram,
            elapsed: total,
            forwarded,
            dropped,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn http2_cli_modes() {
        let base = [
            "xdp-http",
            "--interface",
            "unused",
            "--source",
            "198.18.0.1/24",
            "--target",
            "198.18.0.2",
        ];
        let args = Args::try_parse_from(base).unwrap();
        assert!(!args.http2);
        let args = Args::try_parse_from(base.into_iter().chain(["--http2", "-p", "16"])).unwrap();
        assert!(args.http2);
        assert_eq!(args.parallel, 16);
        let args =
            Args::try_parse_from(base.into_iter().chain(["--http3", "--insecure", "-p", "8"]))
                .unwrap();
        assert!(args.http3 && args.insecure);
        assert_eq!((args.parallel, args.port), (8, 443));
        for tail in [
            vec!["-p", "32"],
            vec!["--http2", "--no-keepalive"],
            vec!["--http2", "-p", "0"],
            vec!["--http3", "--http2"],
            vec!["--http3", "--no-keepalive"],
            vec!["--insecure"],
        ] {
            assert!(Args::try_parse_from(base.into_iter().chain(tail)).is_err());
        }
    }
    #[test]
    fn ports_are_unique_and_quarantined() {
        let mut ports = Ports::new(0, 1);
        for expected in 1024..=65535 {
            assert_eq!(ports.acquire(Duration::ZERO), Some(expected));
        }
        assert_eq!(ports.acquire(Duration::ZERO), None);
        ports.release(1234, Duration::ZERO);
        assert_eq!(ports.acquire(Duration::from_secs(59)), None);
        assert_eq!(ports.acquire(Duration::from_secs(60)), Some(1234));
    }
    #[test]
    fn worker_port_pools_cover_all_ports_without_overlap() {
        for count in [2, 3, 7, 64] {
            let mut seen = vec![false; 65536];
            for id in 0..count {
                let mut ports = Ports::new(id, count);
                let mut first = None;
                while let Some(port) = ports.acquire(Duration::ZERO) {
                    assert!(!seen[port as usize]);
                    seen[port as usize] = true;
                    assert_eq!((port as usize - dispatch::FIRST_PORT) % count, id);
                    first.get_or_insert(port);
                }
                let port = first.unwrap();
                ports.release(port, Duration::ZERO);
                assert_eq!(ports.acquire(Duration::from_secs(59)), None);
                assert_eq!(ports.acquire(Duration::from_secs(60)), Some(port));
            }
            assert!(seen[dispatch::FIRST_PORT..].iter().all(|v| *v));
        }
    }
    #[test]
    fn split_connections_and_merge_statistics() {
        assert_eq!(
            (0..3)
                .map(|id| connection_count(8, 3, id))
                .collect::<Vec<_>>(),
            vec![3, 3, 2]
        );
        let mut sum = Stats::default();
        for n in [2, 3] {
            sum.merge(&Stats {
                started: n + 1,
                completed: n,
                errors: 1,
                connect_errors: 2,
                timeouts: 1,
                bytes: n * 100,
                statuses: [0, 0, n, 0, 0, 0],
            });
        }
        assert_eq!(
            (
                sum.started,
                sum.completed,
                sum.errors,
                sum.connect_errors,
                sum.timeouts,
                sum.bytes
            ),
            (7, 5, 2, 4, 2, 500)
        );
        assert_eq!(sum.statuses[2], 5);
        let mut hist = Histogram::<u64>::new(3).unwrap();
        let mut other = Histogram::<u64>::new(3).unwrap();
        hist.record(10).unwrap();
        other.record_n(100, 3).unwrap();
        hist.add(&other).unwrap();
        assert_eq!(hist.len(), 4);
        assert_eq!(hist.value_at_quantile(0.5), 100);
    }
    #[test]
    fn invalid_worker_configuration_is_rejected_before_network_setup() {
        let base = [
            "xdp-http",
            "--interface",
            "unused",
            "--source",
            "198.18.0.1/24",
            "--target",
            "198.18.0.2",
        ];
        for tail in [
            vec!["--threads", "2", "--connections", "1"],
            vec!["--threads", "2", "--cpus", "0"],
            vec!["--threads", "2", "--queue", "4294967295"],
        ] {
            let args = Args::try_parse_from(base.iter().copied().chain(tail)).unwrap();
            assert!(validate_workers(&args).is_err());
        }
        let cpu = parallel::allowed_cpus().unwrap()[0];
        let duplicate = format!("{cpu},{cpu}");
        let args = Args::try_parse_from(base.iter().copied().chain([
            "--threads",
            "2",
            "--cpus",
            &duplicate,
        ]))
        .unwrap();
        assert!(validate_workers(&args).is_err());
    }
}
