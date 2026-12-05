//! Exercise real smoltcp UDP egress with bounded device backpressure.
use super::*;
use smoltcp::{
    iface::{Config, Interface, SocketSet},
    phy::{Device, DeviceCapabilities, Medium, RxToken, TxToken},
    socket::udp,
    time::Instant as NetInstant,
    wire::{EthernetAddress, EthernetFrame, IpCidr, IpEndpoint, Ipv4Packet, UdpPacket},
};

#[derive(Default)]
struct DeviceStub {
    frames: Vec<Vec<u8>>,
    outstanding: usize,
    completions: usize,
    services: usize,
    blocked: bool,
}
struct Rx;
impl RxToken for Rx {
    fn consume<R, F: FnOnce(&[u8]) -> R>(self, _: F) -> R {
        unreachable!()
    }
}
struct Tx<'a>(&'a mut DeviceStub);
impl TxToken for Tx<'_> {
    fn consume<R, F: FnOnce(&mut [u8]) -> R>(self, len: usize, f: F) -> R {
        let mut bytes = vec![0; len];
        let result = f(&mut bytes);
        self.0.frames.push(bytes);
        self.0.outstanding += 1;
        result
    }
}
impl Device for DeviceStub {
    type RxToken<'a> = Rx;
    type TxToken<'a> = Tx<'a>;
    fn receive(&mut self, _: NetInstant) -> Option<(Rx, Tx<'_>)> {
        None
    }
    fn transmit(&mut self, _: NetInstant) -> Option<Tx<'_>> {
        if self.blocked || self.outstanding != 0 {
            None
        } else {
            Some(Tx(self))
        }
    }
    fn capabilities(&self) -> DeviceCapabilities {
        let mut caps = DeviceCapabilities::default();
        caps.medium = Medium::Ethernet;
        caps.max_transmission_unit = 1514;
        caps
    }
}
impl DeviceStub {
    fn service(&mut self) -> Result<bool> {
        self.services += 1;
        // A submitted frame remains owned by the device across multiple turns.
        if self.services.is_multiple_of(3) {
            self.completions += self.outstanding;
            self.outstanding = 0;
        }
        Ok(self.outstanding == 0)
    }
    fn payloads(&self) -> Vec<Vec<u8>> {
        self.frames
            .iter()
            .map(|wire| {
                let eth = EthernetFrame::new_checked(wire).unwrap();
                let ip = Ipv4Packet::new_checked(eth.payload()).unwrap();
                let udp = UdpPacket::new_checked(ip.payload()).unwrap();
                udp.payload().to_vec()
            })
            .collect()
    }
}
fn fixture(count: usize, queued: usize) -> (DeviceStub, Interface, SocketSet<'static>) {
    let mut device = DeviceStub::default();
    let mut iface = Interface::new(
        Config::new(EthernetAddress([2, 0, 0, 0, 0, 1]).into()),
        &mut device,
        NetInstant::ZERO,
    );
    iface.update_ip_addrs(|addrs| {
        addrs
            .push("198.18.0.1/24".parse::<IpCidr>().unwrap())
            .unwrap()
    });
    let mut sockets = SocketSet::new(vec![]);
    for i in 0..count {
        let mut socket = udp::Socket::new(
            udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 1], vec![0; 128]),
            udp::PacketBuffer::new(vec![udp::PacketMetadata::EMPTY; 64], vec![0; 65536]),
        );
        socket
            .bind((
                "198.18.0.1".parse::<std::net::Ipv4Addr>().unwrap(),
                4000 + i as u16,
            ))
            .unwrap();
        // Broadcast avoids depending on ARP in this UDP/device ownership test.
        let remote = IpEndpoint::new(std::net::Ipv4Addr::BROADCAST.into(), 443);
        for packet in 0..queued {
            socket.send_slice(&[i as u8, packet as u8], remote).unwrap();
        }
        sockets.add(socket);
    }
    (device, iface, sockets)
}

#[test]
fn final_close_single_poll_strands_the_last_datagram() {
    let (mut device, mut iface, mut sockets) = fixture(1, 2);
    iface.poll(NetInstant::ZERO, &mut device, &mut sockets);
    device.service().unwrap();
    // The pre-fix teardown emits the ACK-like predecessor, but strands close.
    assert_eq!(device.payloads(), vec![vec![0, 0]]);
    assert_eq!(queued(&sockets), 2);
    let epoch = Instant::now();
    flush_udp(
        &mut iface,
        &mut device,
        &mut sockets,
        epoch,
        epoch + Duration::from_secs(1),
        DeviceStub::service,
    )
    .unwrap();
    assert_eq!(device.payloads(), vec![vec![0, 0], vec![0, 1]]);
    assert_eq!(device.completions, 2);
    assert_eq!(device.outstanding, 0);
}

#[test]
fn final_close_full_queues_and_device_backpressure_preserve_every_datagram() {
    let (mut device, mut iface, mut sockets) = fixture(4, 64);
    let epoch = Instant::now();
    flush_udp(
        &mut iface,
        &mut device,
        &mut sockets,
        epoch,
        epoch + Duration::from_secs(1),
        DeviceStub::service,
    )
    .unwrap();
    let mut received = device.payloads();
    received.sort();
    let expected: Vec<_> = (0..4)
        .flat_map(|c| (0..64).map(move |p| vec![c, p]))
        .collect();
    assert_eq!(received, expected);
    assert_eq!(device.completions, 256);
    assert_eq!(device.outstanding, 0);
    assert!(queued(&sockets) == 0);
}

#[test]
fn final_close_deadline_keeps_unsent_and_inflight_ownership_visible() {
    for blocked in [true, false] {
        let (mut device, mut iface, mut sockets) = fixture(1, 1);
        device.blocked = blocked;
        let epoch = Instant::now();
        let error = flush_udp(
            &mut iface,
            &mut device,
            &mut sockets,
            epoch,
            epoch,
            DeviceStub::service,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("HTTP/3 final UDP flush timed out")
        );
        assert_eq!(device.completions, 0);
        assert_eq!(device.outstanding, usize::from(!blocked));
        assert_eq!(queued(&sockets), if blocked { 2 } else { 0 });
    }
}

#[test]
fn final_close_service_failure_is_propagated() {
    let (mut device, mut iface, mut sockets) = fixture(1, 1);
    let epoch = Instant::now();
    let error = flush_udp(
        &mut iface,
        &mut device,
        &mut sockets,
        epoch,
        epoch + Duration::from_secs(1),
        |_| anyhow::bail!("injected TX failure"),
    )
    .unwrap_err();
    assert!(error.to_string().contains("injected TX failure"));
    assert!(device.frames.is_empty());
}

#[test]
fn final_close_supersedes_a_buffered_application_datagram() {
    let mut client = Client::new(
        crate::tls::config(b"h3", true).unwrap(),
        "localhost",
        Duration::from_secs(10),
    )
    .unwrap();
    client.pending.extend_from_slice(b"old unsent datagram");
    client.close();
    assert!(client.pending.is_empty());
    assert_eq!(
        client.quic.test_close_code(),
        Some((proto::H3_NO_ERROR, true))
    );
    client.transmit(Instant::now()).unwrap();
    assert!(!client.pending.is_empty());
    let close = client.pending.clone();
    client.close();
    assert_eq!(
        client.pending, close,
        "repeated close must retain the unsent close"
    );
    assert!(
        !client.quic.has_pending_close(),
        "transmit must construct the close"
    );
}

fn queued(sockets: &SocketSet<'_>) -> usize {
    sockets
        .iter()
        .map(|(_, s)| match s {
            smoltcp::socket::Socket::Udp(s) => s.send_queue(),
            _ => unreachable!(),
        })
        .sum()
}
