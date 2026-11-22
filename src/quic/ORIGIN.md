# Source provenance

The QUIC transport and its regression tests were adapted from
[hatoo/shb](https://github.com/hatoo/shb), commit
`e62fec25144ebb96ca3e25982025cb55f74160d1` (MIT; see LICENSE-shb).

The transport remains local Rust code. rustls/ring provide TLS 1.3 and packet
cryptography; Quinn is used only by independent test servers. Adaptations use
`std::time::Instant`, expose the negotiated ALPN and handshake state, and
connect the transport to the xdp-http HTTP/3 scheduler and smoltcp UDP sockets.
The source project's io_uring/GSO worker is not used.
