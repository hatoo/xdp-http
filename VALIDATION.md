# Validation record

Checks performed in the development environment on 2026-11-22:

- `cargo test --locked`: nine tests passed, covering fragmented HTTP responses, every split boundary, Content-Length, chunked encoding and trailers, FIN framing, truncation, ambiguous framing, header limits, large bodies, and source-port uniqueness and reuse delays.
- `cargo clippy --all-targets --locked -- -D warnings`: passed.
- `cargo build --release --locked`: passed.
- `target/release/xdp-http --help`: passed.
- `bash -n scripts/smoke.sh`: passed.

An integration test was attempted with
`unshare --user --map-root-user --net bash scripts/smoke.sh`.
veth creation, offload configuration, HTTP fixture startup, interface queries,
and UMEM initialization succeeded. However, libbpf failed to load BPF programs
with `Operation not permitted`, preventing AF_XDP socket creation.
The host had `kernel.unprivileged_bpf_disabled=2`, and `sudo -n true` failed
because a password was required.

## User-run integration tests with root privileges

Logs shared from `sudo unshare --net bash scripts/smoke.sh` initially confirmed
these results in generic/SKB + copy mode:

| Response framing | Completed | Request errors | Connection errors |
| --- | ---: | ---: | ---: |
| Content-Length | 6419 | 0 | 0 |
| chunked / trailer | 6281 | 0 | 0 |
| Connection close | 2074 | 0 | 0 |

Because bpffs was unavailable, libxdp fell back to a single program without a
dispatcher. These three cases passed. Startup of the fourth case failed with
`Device or resource busy (os error 16)`, and the original script then failed
with `KeyError` while reading the missing statistics.
The logs do not identify the exact source of EBUSY. The dependency code includes
socket deletion and XDP detach handling when a socket is dropped.

To avoid interference from resource reuse, the script was changed to create a
fresh network namespace, veth pair, and server for each case. It now distinguishes
startup failures from expected request errors and checks error types and
statistics consistency. All three Python tests for the validation logic and the
shell syntax check passed.

### All cases passed with the revised script

The user ran the revised script as root. The shared log ended with
`AF_XDP smoke tests passed`.

| Case | Started | Completed | Request errors | Timeouts |
| --- | ---: | ---: | ---: | ---: |
| `/` | 6330 | 6330 | 0 | 0 |
| `/chunked` | 6125 | 6125 | 0 | 0 |
| `/close` | 1808 | 1808 | 0 | 0 |
| `/truncated` | 2165 | 0 | 2165 | 0 |
| `/reset` | 2449 | 0 | 2449 | 0 |
| `/stall` | 2 | 0 | 2 | 2 |

Connection errors were zero in every case. The nonzero exit statuses and
`no HTTP responses completed` messages in the last three cases were expected.
The tests verified response completion, truncated-response and RST detection,
timeouts, and consistent accounting over real AF_XDP traffic.
The bpffs warnings remained, but all cases passed using the single-program fallback.

**The veth integration tests passed in generic/SKB + copy mode. Repeated restarts
on the same queue, native XDP, and zero-copy remain unverified. These tests use a
Python fixture to check functionality; they are not performance benchmarks.**

To run the success and failure cases with host root privileges, execute this
command from the repository root:

```sh
sudo unshare --net bash scripts/smoke.sh
```

The tests use dedicated network namespaces and do not modify existing host NICs.

## Parallel worker implementation

The `--threads` / `--cpus` implementation adds independent per-queue workers,
disjoint source-port pools, TCP steering between workers, ARP reply sharing,
a common start time, coordinated drain, and merged statistics and histograms.

- `cargo test --locked`: 20 tests passed, including port ownership across 2, 3,
  7, and 64 workers, steering across all source ports, bounded forwarding,
  ARP behavior, affinity, common epochs, error/panic cancellation, and aggregation.
- `cargo clippy --all-targets --locked -- -D warnings`: passed.
- `cargo build --release --locked`: passed.
- Python smoke-result validation: four tests passed.
- A two-queue veth pair was successfully created in a user/network namespace.

The smoke suite now runs all six cases with one and two workers, using a fresh
namespace per trial. It checks per-worker progress, aggregate totals, and zero
forwarding drops. The previous root-run results above apply to the earlier
single-worker implementation. The user subsequently ran the updated suite with
host root privileges; all 12 cases passed. No multicore throughput improvement
is claimed from this functional test.

Run the rebuilt binary directly through the smoke script:

```sh
sudo unshare --net bash scripts/smoke.sh
```

This uses `target/release/xdp-http`; updating `/usr/local/bin/xdp-http` or its
file capabilities is not required for the root-run smoke tests. For normal use,
reinstall the rebuilt binary and reapply file capabilities after replacing it.

### Parallel integration results

The shared log ended with `AF_XDP smoke tests passed`. All cases had zero
connection errors and zero `dispatch_drops`.

| Workers | Case | Completed | Request errors | Timeouts | Forwarded packets |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | `/` | 6922 | 0 | 0 | 0 |
| 1 | `/chunked` | 6716 | 0 | 0 | 0 |
| 1 | `/close` | 2216 | 0 | 0 | 0 |
| 1 | `/truncated` | 0 | 2388 | 0 | 0 |
| 1 | `/reset` | 0 | 2539 | 0 | 0 |
| 1 | `/stall` | 0 | 2 | 2 | 0 |
| 2 | `/` | 6502 | 0 | 0 | 3239 |
| 2 | `/chunked` | 6398 | 0 | 0 | 3206 |
| 2 | `/close` | 2101 | 0 | 0 | 4178 |
| 2 | `/truncated` | 0 | 2440 | 0 | 4801 |
| 2 | `/reset` | 0 | 2503 | 0 | 4506 |
| 2 | `/stall` | 0 | 2 | 2 | 3 |

For the two-worker Content-Length case, workers 0 and 1 completed 3268 and 3234
requests respectively. Both workers also made progress in every other case.
The forwarding path was exercised, with no reported forwarding drops. Truncation,
RST, and timeout cases exited with the expected failure status and consistent
aggregate counts. The bpffs warnings remained, but libxdp's single-program
fallback supported both AF_XDP queues successfully.

These runs used the Python fixture and short durations to check correctness.
The small RPS differences between one and two workers do not establish multicore
scaling; a separate benchmark with adequate server capacity is still required.

## HTTP/2 implementation (2026-11-22)

Added a local h2c prior-knowledge engine, using shb's stateless HPACK approach
and adapting its MIT-licensed HPACK/status helpers. Production dependencies
are unchanged: no h2, HPACK, HTTP client library or async runtime was added.

Verified locally:

- 50 default Rust tests passed; the optional interoperability test passed when
  explicitly enabled (51 total with `--include-ignored`).
- The independent hyper-h2 4.3.0 fixture completed four concurrent streams for
  ordinary responses, informational headers, CONTINUATION, trailers and 2 MiB
  bodies requiring stream and connection flow-control updates. Fragmented
  reads/writes were exercised. Truncated bodies, RST_STREAM and timeout cases
  each produced four request errors and zero completions.
- Unit tests cover transport split boundaries, stream multiplexing, SETTINGS
  limits/table-size changes, partial writes, malformed frame/header bounds,
  GOAWAY rejection, timeout cancellation and error accounting without double
  counting. HPACK integer and digit-Huffman examples are retained from shb.
- Clippy with `-D warnings`, release build, shell syntax, four Python smoke
  checker tests and six existing benchmark tests passed.

The interoperability test uses kernel loopback TCP to exercise the protocol
engine without privileges. It does not validate the smoltcp/AF_XDP adapter.
The user subsequently supplied the root-run HTTP/2 log recorded below.
Previous HTTP/1.1 root results above predate this change; a post-change
HTTP/1.1 root run has not been supplied.

```sh
sudo env XDP_HTTP_H2=1 XDP_HTTP_H2_PYTHON=/tmp/xdp-http-h2-venv/bin/python \
  unshare --net bash scripts/smoke.sh
sudo unshare --net bash scripts/smoke.sh
```

See README.md for test environment setup and the supported HTTP/2 subset.
HTTP/2 performance, TLS and physical NIC behavior have not been measured.


### User-confirmed HTTP/2 AF_XDP integration

The supplied log for the HTTP/2 smoke command ended with
`AF_XDP smoke tests passed`. All eight cases passed with both one and two
workers (16 trials), using four streams per TCP connection and generic/SKB +
copy mode. These are functional tests against Python hyper-h2, not throughput
benchmarks against hfast.

| Case | 1 worker: completed / request errors | 2 workers: completed / request errors |
| --- | ---: | ---: |
| `/` | 7,272 / 0 | 7,536 / 0 |
| `/interim` | 5,692 / 0 | 5,644 / 0 |
| `/continuation` | 32 / 0 | 32 / 0 |
| `/trailers` | 5,988 / 0 | 6,028 / 0 |
| `/large` | 262 / 0 | 414 / 0 |
| `/truncated` | 0 / 7,908 | 0 / 7,936 |
| `/reset` | 0 / 12,652 | 0 / 12,708 |
| `/stall` | 0 / 8 | 0 / 8 |

Every case reported zero `connect_errors` and `dispatch_drops`. All successful
requests were counted as 2xx; started requests equaled completions in success
cases and errors in failure cases. Only `/stall` recorded timeouts (eight in
each trial). Both workers made progress in every two-worker case.

The `/large` cases completed 2 MiB bodies, exercising connection and stream
WINDOW_UPDATE handling over smoltcp/AF_XDP. The two-worker case forwarded
295,768 packets without dispatch drops. `/continuation` drained successfully
after the one-second request-start interval (elapsed 1.637 and 1.582 seconds),
with zero timeouts. The error messages in `/truncated`, `/reset`, and `/stall`
are expected because those cases deliberately complete no valid responses.

## HTTP/3 implementation and AF_XDP validation (2026-11-22)

The local QUIC and QPACK implementation is adapted from shb commit
`e62fec25144ebb96ca3e25982025cb55f74160d1`, with retained MIT notices and
transport regression tests. Production dependencies add rustls/ring and
webpki-roots; Quinn and Tokio are test-only. UDP goes through smoltcp and
AF_XDP, with software dispatch by destination port across workers.

Verification:

- 292 default Rust tests passed; four external-fixture tests are ignored by
  default. The hyper-h2 and aioquic interoperability tests were also run
  explicitly. The two inherited external-server QUIC tests remain opt-in.
- Independent Quinn transport tests pass with lost, reordered and duplicate
  receive-credit grants. They verify received byte contents across many
  receive windows, in addition to local packet/framing regression tests.
- Independent aioquic 1.3.0 loopback tests pass with four concurrent streams:
  ordinary responses, informational headers, trailers, 2 MiB bodies,
  truncated responses, reset and stall. The self-signed fixture certificate
  is rejected when verification is enabled, before any request starts.
  aioquic's high-level response API lacks informational-response state, so
  only the fixture's 103 HEADERS frame is explicitly encoded on a QUIC stream.
- Root integration ran autonomously with the installed development runner:
  `sudo -n /usr/local/sbin/xdp-http-dev smoke`. All 42 cases passed:
  12 HTTP/1.1, 16 HTTP/2 and 14 HTTP/3. Thus HTTP/1.1 and H2 were also checked
  again after the UDP and worker changes.

The HTTP/3 cases used four request streams per connection, generic/SKB + copy
mode, and one or two workers. Successful cases use a five-second request
timeout to allow large encrypted responses from the Python fixture to drain;
error cases retain the one-second timeout. Request starts stop after one second.

| H3 case | 1 worker: completed / errors | 2 workers: completed / errors |
| --- | ---: | ---: |
| `/` | 4,722 / 0 | 4,896 / 0 |
| `/interim` | 4,508 / 0 | 4,782 / 0 |
| `/trailers` | 4,469 / 0 | 4,568 / 0 |
| `/large` | 16 / 0 | 16 / 0 |
| `/truncated` | 0 / 4,795 | 0 / 4,626 |
| `/reset` | 0 / 5,445 | 0 / 5,751 |
| `/stall` | 0 / 8 | 0 / 8 |

All H3 cases reported zero connection errors and dispatch drops. All started
requests were accounted for as completions or errors; only the stall cases
reported timeouts (eight each). Both workers made progress. The full local
log is retained at `target/h3-validation/smoke.log` (ignored build artifacts).

These are correctness tests against independent Python servers, not maximum
throughput measurements. HTTP/3 performance against hfast, physical NICs,
native XDP and zero-copy have not been benchmarked. See README.md for the
supported benchmark subset and certificate/latency/byte-count semantics.
