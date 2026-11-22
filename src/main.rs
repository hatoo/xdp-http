mod device;
mod http;

use anyhow::{Context, Result, ensure};
use clap::Parser;
use hdrhistogram::Histogram;
use smoltcp::{
    iface::{Config, Interface, SocketHandle, SocketSet},
    socket::tcp,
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
#[command(
    version,
    about = "HTTP/1.1 load generator over AF_XDP + smoltcp (Linux, IPv4)"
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
    #[arg(long, default_value_t = 80)]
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
    /// Use native driver XDP instead of generic/SKB mode
    #[arg(long)]
    native: bool,
    #[arg(long, requires = "native")]
    zero_copy: bool,
    #[arg(long)]
    no_keepalive: bool,
}
struct Connection {
    handle: SocketHandle,
    port: Option<u16>,
    connected_at: Instant,
    started: Option<Instant>,
    sent: usize,
    response: http::Response,
}
#[derive(Default)]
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
}
impl Ports {
    fn new() -> Self {
        Self {
            available: vec![Duration::ZERO; 64512],
            next: 0,
        }
    }
    fn acquire(&mut self, now: Duration) -> Option<u16> {
        for _ in 0..self.available.len() {
            let i = self.next;
            self.next = (i + 1) % self.available.len();
            if self.available[i] <= now {
                self.available[i] = Duration::MAX;
                return Some((i + 1024) as u16);
            }
        }
        None
    }
    fn release(&mut self, port: u16, now: Duration) {
        self.available[port as usize - 1024] = now + Duration::from_secs(60);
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
        .unwrap_or_else(|| format!("{}:{}", args.target, args.port));
    ensure!(
        !host.is_empty() && host.bytes().all(|b| b.is_ascii_graphic()),
        "invalid Host header"
    );
    ensure!(
        host.len() + args.path.len() <= 16384,
        "request is too large"
    );
    let (mac, mtu) = interface_info(&args.interface)?;
    ensure!(mtu >= 1500, "interface MTU must be at least 1500");
    let request = format!("GET {} HTTP/1.1\r\nHost: {}\r\nUser-Agent: xdp-http/0.1\r\nAccept: */*\r\nConnection: {}\r\n\r\n", args.path, host, if args.no_keepalive { "close" } else { "keep-alive" }).into_bytes();
    let stopped = Arc::new(AtomicBool::new(false));
    let flag = stopped.clone();
    ctrlc::set_handler(move || flag.store(true, Ordering::Relaxed))?;
    let mut device =
        device::XdpDevice::new(&args.interface, args.queue, args.native, args.zero_copy)?;
    let epoch = Instant::now();
    let mut config = Config::new(mac.into());
    let mut seed = [0u8; 8];
    use std::io::Read;
    std::fs::File::open("/dev/urandom")?.read_exact(&mut seed)?;
    config.random_seed = u64::from_ne_bytes(seed);
    let mut iface = Interface::new(config, &mut device, net_time(epoch));
    iface.update_ip_addrs(|addrs| {
        addrs.push(cidr).unwrap();
    });
    if let Some(gateway) = args.gateway {
        iface
            .routes_mut()
            .add_default_ipv4_route(gateway)
            .map_err(|_| anyhow::anyhow!("route table full"))?;
    }
    ensure!(
        source.contains_addr(&args.target) || args.gateway.is_some(),
        "off-subnet target requires --gateway"
    );
    let mut sockets = SocketSet::new(vec![]);
    let mut connections = Vec::new();
    for _ in 0..args.connections {
        let mut socket = tcp::Socket::new(
            tcp::SocketBuffer::new(vec![0; 65536]),
            tcp::SocketBuffer::new(vec![0; 16384]),
        );
        socket.set_nagle_enabled(false);
        connections.push(Connection {
            handle: sockets.add(socket),
            port: None,
            connected_at: epoch,
            started: None,
            sent: 0,
            response: http::Response::default(),
        });
    }
    let mut stats = Stats::default();
    let mut histogram = Histogram::<u64>::new(3)?;
    let mut ports = Ports::new();
    let timeout = Duration::from_secs(args.timeout);
    let duration = Duration::from_secs(args.duration);
    eprintln!(
        "{} -> {}:{}; {} connections; {}s; queue {}",
        args.source, args.target, args.port, args.connections, args.duration, args.queue
    );
    loop {
        device.service()?;
        iface.poll(net_time(epoch), &mut device, &mut sockets);
        let now = Instant::now();
        let elapsed = now.duration_since(epoch);
        let sending = elapsed < duration && !stopped.load(Ordering::Relaxed);
        for c in &mut connections {
            let socket = sockets.get_mut::<tcp::Socket>(c.handle);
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
                    failed = socket.state() != tcp::State::CloseWait || c.response.eof().is_err();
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
        if !sending && connections.iter().all(|c| c.started.is_none()) {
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
    println!(
        "elapsed_seconds: {total:.3}\nstarted: {}\ncompleted: {}\nrequest_errors: {}\nconnect_errors: {}\ntimeouts: {}\nresponse_bytes: {}\nrps: {:.2}",
        stats.started,
        stats.completed,
        stats.errors,
        stats.connect_errors,
        stats.timeouts,
        stats.bytes,
        stats.completed as f64 / total
    );
    println!(
        "status_2xx: {}\nstatus_3xx: {}\nstatus_4xx: {}\nstatus_5xx: {}",
        stats.statuses[2], stats.statuses[3], stats.statuses[4], stats.statuses[5]
    );
    println!(
        "latency_us: mean={:.1} p50={} p95={} p99={} max={}",
        histogram.mean(),
        histogram.value_at_quantile(0.50),
        histogram.value_at_quantile(0.95),
        histogram.value_at_quantile(0.99),
        histogram.max()
    );
    ensure!(
        stats.completed > 0,
        "no HTTP responses completed; check queue steering, routing, ARP, and target"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ports_are_unique_and_quarantined() {
        let mut ports = Ports::new();
        for expected in 1024..=65535 {
            assert_eq!(ports.acquire(Duration::ZERO), Some(expected));
        }
        assert_eq!(ports.acquire(Duration::ZERO), None);
        ports.release(1234, Duration::ZERO);
        assert_eq!(ports.acquire(Duration::from_secs(59)), None);
        assert_eq!(ports.acquire(Duration::from_secs(60)), Some(1234));
    }
}
