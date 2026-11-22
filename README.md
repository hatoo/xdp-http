# xdp-http

An HTTP/1.1 load generator for Linux using AF_XDP and smoltcp.
It handles Ethernet, ARP, IPv4, and TCP through smoltcp instead of kernel TCP sockets.
xsk-rs and libxdp manage AF_XDP UMEM, rings, and XDP program loading.

## Build

Requires Rust with edition 2024 and let-chain support, a C compiler, pkg-config,
libclang, libelf, and zlib. On Ubuntu or Debian:

```sh
sudo apt-get install build-essential pkg-config libclang-dev libelf-dev zlib1g-dev iproute2 ethtool python3
cargo build --release --locked
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
```

libxdp and libbpf are built through their dependency crates. The libxdp features
`use_cc_build` and `use_precompiled_bpf` avoid build-time writes to the Cargo
registry and the requirement for llc.

## Run

```sh
sudo target/release/xdp-http \
  --interface eth1 \
  --source 192.0.2.10/24 \
  --target 192.0.2.20 --port 8080 \
  --host example.test --path / \
  --connections 64 --duration 10 --timeout 5
```

- **Use a dedicated NIC or queue.** The default libxdp XDP program redirects traffic from the registered RX queue to AF_XDP. Running it on a management NIC affects normal traffic.
- `--source` must be an unused IPv4 address reserved for smoltcp. Do not assign the same address to Linux.
- Bring the NIC up beforehand and set its MTU to at least 1500. The MAC address is read from the interface.
- The default is generic/SKB + copy mode. Use `--native` for driver mode or `--native --zero-copy` to require zero-copy. Unsupported modes fail rather than silently falling back.
- The default RX queue is 0; select another with `--queue N`. Configure RSS or NIC filters so that IPv4/TCP responses and ARP reach that queue. A dedicated NIC with a single queue makes initial testing easier.
- For destinations outside the local subnet, specify a gateway, such as `--gateway 192.0.2.1`.
- The process needs permission to load BPF programs, administer the network, and lock UMEM. Run the initial test as root. If UMEM initialization fails, also check the memlock limit.

Run `target/release/xdp-http --help` for all options.

## Isolated integration tests

After building, run the following command. Each test case creates a fresh network
namespace, veth pair, and server, then removes them on exit. Existing host NICs
and IP addresses are left unchanged.

```sh
sudo unshare --net bash scripts/smoke.sh
```

The script checks successful responses with Content-Length, chunked encoding,
and connection-close framing, plus error accounting for truncated responses,
RSTs, and timeouts. It disables veth transmit checksum and GSO offloads so that
AF_XDP receives packets with completed checksums. Depending on host settings,
root inside a user namespace alone may not have permission to load BPF programs.

## Features and measurement semantics

- IPv4 and HTTP/1.1 GET. DNS, TLS, HTTP/2, IPv6, VLANs, and HTTP pipelining are not supported.
- One thread and one RX queue. This is a closed-loop generator: each connection waits for the entire response before sending its next request. The event loop busy-polls.
- Keep-alive is enabled by default. Use `--no-keepalive` to reconnect for every request.
- Supports Content-Length, chunked encoding with extensions and trailers, and response termination by FIN. Bodies are streamed without retaining their contents. HTTP/1.0 connections are not reused.
- Headers are limited to 32 KiB and 128 fields; trailers are limited to 32 KiB in total. Ambiguous Content-Length / Transfer-Encoding framing is rejected.
- Latency runs from the start of writing the request into the TCP send buffer to receipt of the entire response. It excludes TCP connection establishment. Mean, p50, p95, p99, and maximum latency are reported in microseconds for completed HTTP responses. HTTP 4xx and 5xx responses are included and counted separately by status class.
- RPS is completed responses divided by total elapsed seconds, including connection establishment and the final response drain. After `--duration`, the generator stops starting new requests and waits for pending responses until their `--timeout`. Ctrl-C follows the same shutdown behavior.
- `request_errors` counts HTTP/TCP errors and timeouts after a request starts. `connect_errors` counts connection establishment failures. `timeouts` is a subset of `request_errors`. `response_bytes` includes both HTTP headers and bodies.
- Connections are terminated with TCP abort, which sends RST. Released source ports are not reused for 60 seconds. If the single source IP runs out of ports, new connections wait until a port becomes available. This can limit workloads that reconnect for each request.
- The process exits with a nonzero status if no response completes. If at least one response completes, it prints statistics and exits successfully even if other requests failed.

RX and TX use separate frame pools. TX frames are not reused until their
completions are consumed. The smoltcp boundary involves copies and an allocation
for each received packet. `--zero-copy` controls the NIC-to-UMEM path; it does
not make the entire application copy-free. Measure performance on your target NIC.

## Validation

The build, nine Rust unit tests, Clippy, and three Python tests for smoke-test
result validation passed. A user-run test with root privileges also passed all
six veth integration cases in generic/SKB + copy mode. Native XDP, zero-copy,
and repeated restarts on the same queue remain unverified.
See [VALIDATION.md](VALIDATION.md) for details.

References: [Linux AF_XDP documentation](https://docs.kernel.org/networking/af_xdp.html),
[xsk-rs](https://docs.rs/xsk-rs/0.8.0/xsk_rs/), and
[smoltcp Device](https://docs.rs/smoltcp/0.12.0/smoltcp/phy/trait.Device.html).
