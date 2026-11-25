# xdp-http

An HTTP/1.1, HTTP/2 and HTTP/3 load generator for Linux using AF_XDP and smoltcp.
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
- The first RX queue is 0; select another with `--queue N`. Each worker owns one consecutive queue. Configure RSS or NIC filters so that IPv4/TCP responses and ARP reach the bound queues. Packets landing on an unbound queue cannot be recovered by software steering.
- For destinations outside the local subnet, specify a gateway, such as `--gateway 192.0.2.1`.
- The process needs permission to load BPF programs, administer the network, and lock UMEM. Run the initial test as root. If UMEM initialization fails, also check the memlock limit.

Run `target/release/xdp-http --help` for all options.

## Multiple cores

Use `--threads N` (default: 1, maximum: 64) to start N workers. `--connections`
is the total across all workers, split evenly with the remainder assigned to
lower worker IDs. The thread count must not exceed the connection count.

```sh
sudo target/release/xdp-http \
  --interface eth1 --source 192.0.2.10/24 \
  --target 192.0.2.20 --port 8080 \
  --threads 4 --cpus 2,4,6,8 --connections 256 --duration 10
```

The NIC must have RX and TX queues `--queue` through `--queue + N - 1`
available. This example binds queues 0–3. Configure the dedicated NIC's queue
count and RSS table before starting; xdp-http does not change NIC settings.
A single-queue interface cannot run multiple workers. For local testing, the
smoke script creates a veth pair with the required queue count.

`--cpus` pins each worker to the corresponding CPU ID. Supply exactly N distinct
IDs from the process's allowed affinity mask. Without it, Linux schedules the
workers within the inherited affinity mask. Running with a one-CPU `taskset`
mask still limits all workers to that CPU.

Each worker owns its UMEM, AF_XDP rings, smoltcp stack, sockets, and counters.
All workers share the source IP and MAC, but use disjoint source-port pools:
worker i owns ports `1024 + i + k * N`. TCP packets arriving on a different
worker's RX queue are forwarded to their owner through bounded channels.
ARP replies are shared so all stacks can resolve neighbors; ARP requests are
answered only by the receiving worker. This avoids requiring an RSS mapping
that exactly matches the port partition, at the cost of packet copies and
cross-thread communication. RSS must still route traffic to bound queues.

Workers use a common start time. Final RPS is total completed requests divided
by the common elapsed wall time; latency histograms are merged before computing
percentiles. A worker that finishes its requests keeps polling and forwarding
until all workers finish. Worker failures stop new requests in the other workers
and cause a nonzero exit after cleanup.

Output includes `threads`, per-worker started/completed counts,
`forwarded_packets` (including ARP reply copies), and `dispatch_drops` for full
or disconnected forwarding channels. Packet queues are bounded at 4096 entries
per worker. Forwarding drops may trigger TCP retransmissions or timeouts.
UMEM allocation is approximately 16 MiB per worker, in addition to TCP buffers.
Multiple workers increase the required memory and memlock allowance.

## Passwordless development runner (optional)

For a trusted development machine, install one root-owned entry point instead
of entering a password for each test. This deliberately trusts the editable
repository, its binaries, the fixture environment and benchmark arguments:
**the permitted user effectively has root execution access**. The network
namespaces isolate test interfaces, not root filesystem access.

One-time setup (build the release binary separately as your normal user):

```sh
python3 -m venv ~/.local/share/xdp-http/h2-venv
~/.local/share/xdp-http/h2-venv/bin/pip install -r scripts/h2-requirements.txt -r scripts/h3-requirements.txt
python3 scripts/install_dev_runner.py --check
sudo python3 scripts/install_dev_runner.py
sudo -n /usr/local/sbin/xdp-http-dev status
```

The installer creates `/usr/local/sbin/xdp-http-dev`,
`/etc/xdp-http-dev.json` and `/etc/sudoers.d/xdp-http-dev`, owned by root.
The NOPASSWD rule applies only to this entry point for the installing user
(`SUDO_USER`); `--user NAME` can select another local non-root user. Sudoers
syntax is checked with `visudo`. No capability is added to bash or Python.
HTTP/2 fixture dependencies are installed by the normal user, not by root.

After installation, these commands can run unattended, including from Codex:

```sh
sudo -n /usr/local/sbin/xdp-http-dev smoke
sudo -n /usr/local/sbin/xdp-http-dev smoke-h2
sudo -n /usr/local/sbin/xdp-http-dev smoke --xdp /absolute/path/to/candidate
sudo -n /usr/local/sbin/xdp-http-dev smoke-h2 --xdp /absolute/path/to/candidate
sudo -n /usr/local/sbin/xdp-http-dev compare --server hfast
sudo -n /usr/local/sbin/xdp-http-dev peak --help
```

`smoke` runs all three protocols (42 cases); `smoke-h2` runs only HTTP/2.
Both create fresh network namespaces. By default they use the configured
checkout's `target/release/xdp-http`. `--xdp` selects an existing executable by
absolute path, resolves symlinks, and passes it to every protocol/worker case.
Each case logs the binary's SHA-256 and resolved path to stderr. Keep selected
binaries immutable for the duration of a suite; the runner does not copy them.
Fixture scripts still come from the configured checkout. `compare` and `peak`
pass arguments directly to their respective
benchmark scripts. The runner uses a fixed PATH and discards caller environment
overrides, retaining the configured user identity for result-file ownership.
Changes to project code and release builds take effect immediately; reinstall
only after moving the repository or changing the runner/configuration itself.
The stable fixture venv avoids depending on a directory under `/tmp`.

An older installed runner rejects `--xdp`; updating the repository alone does
not update that root-owned entry point. After reviewing/updating the configured
checkout, run `sudo python3 scripts/install_dev_runner.py` from that checkout
to reinstall. Installing from a worktree changes the configured repository;
select a worktree binary with `--xdp` when you intend to keep existing fixtures.
Setting `XDP_HTTP_BIN` in the caller environment does not override the installed
runner's choice. For direct root invocations of `smoke.sh`, the existing
`XDP_HTTP_BIN` environment option remains available.

To revoke access and remove the installed entry point:

```sh
sudo rm /etc/sudoers.d/xdp-http-dev
sudo rm /usr/local/sbin/xdp-http-dev /etc/xdp-http-dev.json
```

## Isolated integration tests

After building, run the following command. Each test case creates a fresh network
namespace, veth pair, and server, then removes them on exit. Existing host NICs
and IP addresses are left unchanged.

```sh
sudo unshare --net bash scripts/smoke.sh
```

The default suite runs HTTP/1.1 (12 trials), HTTP/2 (16) and HTTP/3 (14),
with one and two workers. Install both fixture requirements files as described
above before running the full suite. To run only the original HTTP/1.1 cases,
use `sudo env XDP_HTTP_H1_ONLY=1 unshare --net bash scripts/smoke.sh`.
It checks that every worker starts requests, verifies aggregate counters, and
rejects forwarding drops. It checks successful responses with Content-Length, chunked encoding,
and connection-close framing, plus error accounting for truncated responses,
RSTs, and timeouts. It disables veth transmit checksum and GSO offloads so that
AF_XDP receives packets with completed checksums. Depending on host settings,
root inside a user namespace alone may not have permission to load BPF programs.

## HTTP/2 (h2c prior knowledge)

Add `--http2 --parallel 32` to the usual command:

```sh
sudo target/release/xdp-http --interface xdp-client --source 198.18.0.1/24 \
  --target 198.18.0.2 --port 8080 --http2 --connections 8 --parallel 32 \
  --threads 2 --duration 10
```

`--connections` remains the total number of TCP connections across workers.
`--parallel` (or `-p`, default 32, maximum 4096) limits simultaneous requests
**per connection**, additionally bounded by the server's SETTINGS. The example
allows up to 256 active streams. HTTP/1.1 remains the default.

The HTTP/2 engine is implemented locally, following [shb](https://github.com/hatoo/shb),
with its HPACK and status helpers adapted under the [MIT license](src/http2/LICENSE-shb).
No HTTP/2 library, async runtime, or kernel TCP socket is used by the load generator.
It supports SETTINGS/ACK, multiplexing, fragmented HEADERS/CONTINUATION,
informational responses, trailers, PING, receive flow control, RST_STREAM,
GOAWAY draining and per-stream cancellation on timeout. Content-Length, when
present, is checked against received DATA excluding padding.

This mode is cleartext GET only: TLS/ALPN, HTTP/1.1 Upgrade, uploads and server
push are not implemented. Like shb, it advertises a zero-sized HPACK dynamic
table and pre-encodes reusable requests. It decodes status and Content-Length
(including Huffman digits); other fields are skipped, not fully semantically
validated. Encoded response header blocks are limited to 32 KiB. It waits for
SETTINGS acknowledgement before opening streams. `--no-keepalive` conflicts
with `--http2`.

HTTP/2 latency starts when a stream is queued, including any wait for TCP to
accept those bytes, and ends at END_STREAM. Reset, refused and GOAWAY-rejected
streams count as request errors; requests are not silently replayed. TCP or
HTTP/2 handshake failures and a connection with no stream progress for
`--timeout` count as connection errors. `response_bytes` counts all received
HTTP/2 bytes, including frames and connection control traffic. These semantics
are not identical to every other benchmark tool.

An independent Python hyper-h2 server is used **only for tests**:

```sh
python3 -m venv /tmp/xdp-http-h2-venv
/tmp/xdp-http-h2-venv/bin/pip install -r scripts/h2-requirements.txt
XDP_HTTP_H2_PYTHON=/tmp/xdp-http-h2-venv/bin/python \
  cargo test hyper_h2_interoperability -- --ignored
sudo env XDP_HTTP_H2=1 XDP_HTTP_H2_PYTHON=/tmp/xdp-http-h2-venv/bin/python \
  unshare --net bash scripts/smoke.sh
```

The root HTTP/2 smoke suite runs eight cases with one and two workers, including
2 MiB bodies that require both connection and stream WINDOW_UPDATE frames.

## HTTP/3 (QUIC v1)

```sh
sudo target/release/xdp-http --interface xdp-client --source 198.18.0.1/24 \
  --target 198.18.0.2 --port 8080 --http3 --server-name localhost --insecure \
  --connections 4 --parallel 8 --threads 2 --duration 10
```

`--http3` uses UDP and TLS 1.3 with ALPN `h3`; the default port is 443.
`--connections` is the total number of QUIC connections across workers, and
`--parallel` limits concurrent request streams per connection (default 32).
The example permits up to 32 concurrent requests. HTTP/1.1 remains the default;
`--http2` and `--http3` are mutually exclusive.

Certificate chain and server-name verification are enabled by default using
Mozilla roots from webpki-roots. `--server-name` controls SNI and verification;
it defaults to the name in `--host`, or the target IP if no host was given.
`--host` controls the HTTP authority independently. `--insecure` explicitly
skips certificate chain/name checks for a test server; TLS handshake signatures
and packet authentication are still checked. TLS resumption and 0-RTT are off.
HTTP/1.1 and HTTP/2 TLS remain unsupported.

The local QUIC, HTTP/3 and QPACK code is adapted from shb under MIT (see
[src/quic/ORIGIN.md](src/quic/ORIGIN.md) and
[src/http3/ORIGIN.md](src/http3/ORIGIN.md)). rustls/ring supply TLS and
cryptography. There is no production dependency on Quinn, h3, Tokio or kernel
UDP sockets. Each worker owns its smoltcp UDP sockets, QUIC connections and
AF_XDP queue. UDP responses received on another queue are forwarded to the
worker owning their destination port, using the same port partition as TCP.

The benchmark subset supports GET, static QPACK (dynamic capacity zero),
multiple streams, flow control, ACK/loss recovery, congestion control, Retry,
key updates, informational responses, trailers, stream reset/cancellation and
GOAWAY draining. Requests rejected by GOAWAY or reset count as errors and are
not replayed. Headers are bounded to 32 KiB encoded; Content-Length and final
stream framing are checked. Other header values are skipped rather than fully
semantically validated. Server push, migration, multipath, uploads, HTTP
Datagrams and QUIC v2 are not supported. Outgoing datagrams are capped at 1200
bytes; there is no path MTU probing or UDP GSO at the smoltcp boundary.

H3 latency starts when the request stream is opened/queued and ends when its
complete response and QUIC FIN arrive. It excludes the TLS handshake but
includes stream send-credit and retransmission delays. `response_bytes`
counts consumed decrypted HTTP/3 stream bytes (including control streams),
not QUIC/TLS/UDP/IP overhead. Requests drain until completion or timeout after
the requested duration. The transport idle timeout is longer than the request
timeout so idle transport closure does not replace request timeout accounting.

The independent fixture uses aioquic only for tests:

```sh
~/.local/share/xdp-http/h2-venv/bin/pip install -r scripts/h3-requirements.txt
XDP_HTTP_H3_PYTHON=$HOME/.local/share/xdp-http/h2-venv/bin/python \
  cargo test aioquic_interoperability -- --ignored
sudo -n /usr/local/sbin/xdp-http-dev smoke
```

The existing installed development runner can run the expanded suite without
reinstallation. For a standalone H3-only root run:

```sh
sudo env XDP_HTTP_H3=1 \
  XDP_HTTP_H3_PYTHON="$HOME/.local/share/xdp-http/h2-venv/bin/python" \
  unshare --net bash scripts/smoke.sh
```

The independent H3 fixture drains at most 16 ready UDP datagrams per callback,
then flushes each affected aioquic connection once. This reduces fixture CPU
work during large-response tests while retaining the original QUIC engine,
response sizes and test deadlines. Timers still transmit immediately outside a
receive batch. For a direct fixture invocation, `--receive-mode asyncio` selects
the original receive path; the default is `--receive-mode batched`. The batching
contracts, including real IPv4/IPv6 sockets, run without root:

```sh
"$HOME/.local/share/xdp-http/h2-venv/bin/python" -m unittest discover \
  -s tests -p 'test_h3_batch_server.py' -v
```

## Features and measurement semantics

- IPv4 GET over HTTP/1.1, cleartext HTTP/2, or HTTP/3 with TLS 1.3. DNS, IPv6, VLANs, and HTTP/1.1 pipelining are not supported.
- One RX queue per worker. This is a closed-loop generator: HTTP/1.1 waits for the entire response before sending the next request; HTTP/2 and HTTP/3 maintain up to `--parallel` active streams per connection. The event loop busy-polls.
- HTTP/1.1 keep-alive is enabled by default. Use `--no-keepalive` to reconnect for every request.
- Supports Content-Length, chunked encoding with extensions and trailers, and response termination by FIN. Bodies are streamed without retaining their contents. HTTP/1.0 connections are not reused.
- HTTP/1.1 headers are limited to 32 KiB and 128 fields; trailers are limited to 32 KiB in total. Ambiguous Content-Length / Transfer-Encoding framing is rejected.
- Latency runs from the start of writing the request into the TCP send buffer to receipt of the entire response. It excludes TCP connection establishment. Mean, p50, p95, p99, and maximum latency are reported in microseconds for completed HTTP responses. HTTP 4xx and 5xx responses are included and counted separately by status class.
- RPS is completed responses divided by total elapsed seconds, including connection establishment and the final response drain. After `--duration`, the generator stops starting new requests and waits for pending responses until their `--timeout`. Ctrl-C follows the same shutdown behavior.
- `request_errors` counts HTTP/TCP errors and timeouts after a request starts. `connect_errors` counts connection establishment failures. `timeouts` is a subset of `request_errors`. `response_bytes` includes both HTTP headers and bodies.
- HTTP/1.1 and HTTP/2 connections are terminated with TCP abort, which sends RST. Released source ports are not reused for 60 seconds. If the single source IP runs out of ports, new connections wait until a port becomes available. This can limit workloads that reconnect for each request.
- The process exits with a nonzero status if no response completes. If at least one response completes, it prints statistics and exits successfully even if other requests failed.

RX and TX use separate frame pools. TX frames are not reused until their
completions are consumed. The smoltcp boundary involves copies and an allocation
for each received packet. `--zero-copy` controls the NIC-to-UMEM path; it does
not make the entire application copy-free. Measure performance on your target NIC.

## Validation

The unprivileged script contracts run in GitHub Actions and locally with:

```sh
python3 -m unittest discover -s scripts -p 'test_*.py' -v
python3 -m unittest discover -s benchmarks -p 'test_*.py' -v
bash -n scripts/smoke.sh
```

The smoke dispatch tests substitute networking, servers, and client statistics
while exercising the real shell recursion and statistics checker. They verify
binary selection and failure propagation; they do not replace the root-run
AF_XDP protocol tests above.

The original HTTP/1.1 parallel implementation passed 20 Rust tests, Clippy, the release build,
and four Python tests for smoke-test validation. Tests cover port partitioning,
TCP steering, ARP sharing, channel backpressure, CPU affinity, worker failure
and panic cancellation, and statistics aggregation. The updated implementation passed all 12 root-run veth integration cases
with one and two workers in generic/SKB + copy mode. Both workers made progress,
and forwarding drops were zero in every case.
HTTP/2 has additional framing and accounting unit tests plus an independent
hyper-h2 loopback interoperability test. The user-provided root-run log confirms
all 16 HTTP/2 AF_XDP integration cases passed with one and two workers in
generic/SKB + copy mode, with zero connection errors and forwarding drops.
After adding HTTP/3, all 42 root-run AF_XDP cases passed (12 HTTP/1.1,
16 HTTP/2, 14 HTTP/3). H3 uses an independent aioquic server; the transport
also passes Quinn interoperability tests with loss/reordering of credit grants.
Native XDP, zero-copy, and repeated restarts on the same queue remain unverified.
A [comparison against shb with hfast](benchmarks/HFAST_RESULTS.md) measured
one- and two-worker throughput: at 256 total connections, xdp-http reached
209,823 and 413,529 median RPS respectively on WSL/veth in generic/SKB + copy mode.
An [equal-core throughput search](benchmarks/PEAK_RESULTS.md) assigned eight
physical cores to hfast and eight to each client. With SMT enabled, 16 workers
and 1024 connections produced a confirmed median of 1,859,103 RPS for xdp-http
versus 1,567,962 RPS for shb (15 seconds × three trials). This is a WSL/veth
result with offloads disabled, not a physical-NIC performance claim.

See [VALIDATION.md](VALIDATION.md) for details.

References: [Linux AF_XDP documentation](https://docs.kernel.org/networking/af_xdp.html),
[xsk-rs](https://docs.rs/xsk-rs/0.8.0/xsk_rs/), and
[smoltcp Device](https://docs.rs/smoltcp/0.12.0/smoltcp/phy/trait.Device.html).

## Comparing HTTP/2 and HTTP/3 with shb

The comparison runner supports `--protocol h1|h2|h3` (default `h1`). H2 and H3
currently require `--server hfast`. `--parallel` sets streams per connection
for both clients; `--shb-batch-linger` optionally overrides shb's batching delay.

```sh
sudo -n /usr/local/sbin/xdp-http-dev compare --server hfast --protocol h2 \
  --parallel 32 --shb-batch-linger 1 --connection-counts 16,64
sudo -n /usr/local/sbin/xdp-http-dev compare --server hfast --protocol h3 \
  --parallel 32 --shb-batch-linger 1 --connection-counts 16,64
```

H2 uses cleartext prior knowledge; H3 uses QUIC with hfast's self-signed
certificate. Both clients skip chain/name verification in this benchmark.
The runner starts only the relevant hfast listener, pins its workers after
initialization, and records all server-thread affinities and CPU times. Each
trial uses fresh network namespaces and the same offload settings for both
clients. Failed trials are never counted as successful performance samples.

See [H2/H3 comparison results](benchmarks/H2_H3_RESULTS.md) for the measured
one-, two-, eight- and sixteen-worker results and their limitations.
The subsequent [H2 optimization measurements](benchmarks/H2_OPTIMIZATION.md)
show a 12.5–16.4% throughput improvement over that version at 64 connections.
