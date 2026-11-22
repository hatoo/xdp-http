# HTTP/2 hot-path optimization

Measured 2026-11-22 against hfast on WSL/veth. Baseline: `6971f0f`.
The optimized client improves median throughput by 12.5–16.4% in this sweep.

| Workers | Before RPS | After RPS | Improvement |
| ---: | ---: | ---: | ---: |
| 1 | 2,237,282 | 2,603,627 | 16.4% |
| 2 | 4,221,258 | 4,749,621 | 12.5% |
| 8 | 11,456,404 | 12,995,655 | 13.4% |
| 16 | 13,215,390 | 14,992,029 | 13.4% |

## Changes

- Encode the prebuilt request header block directly into the output buffer;
  allocate a temporary prefix only when the peer changes its HPACK table size.
- Parse complete incoming frames directly from the TCP receive slice, and decode
  complete HEADERS blocks without allocating a separate vector. Fragmented
  frames and CONTINUATION blocks still retain bounded reassembly buffers.
- Check the oldest live stream for expiration instead of scanning every stream
  on each poll. Stream IDs and start times increase together; the ordered map
  already removes completed/reset streams, including out-of-order responses.
- Append the nine-byte frame header in one operation.

The stream map, header validation, flow control, response accounting, and
latency recording remain enabled. No protocol/library or CLI changes.
A baseline CPU-clock profile identified copying, allocation/freeing, and
ordered stream management among the hot paths. The changes above reduce some
of that work; the measured gain is for the combined change, not an attribution
of speedup to each individual optimization.

## Measurement

- HTTP/2 cleartext prior knowledge, GET `/`, 13-byte body, no extra headers.
- 64 TCP connections, 32 concurrent streams per connection.
- Each binary: three independent five-second measured trials per configuration;
  separate one-second warmups. Before/after order: before→after, after→before,
  before→after. shb is also run as a control in each comparison invocation.
- Physical profile: 1/2/8 client workers, client CPU pool
  `17,19,21,23,24,26,28,30`, eight hfast workers on `0,2,4,6,8,10,12,14`.
- SMT profile: 16 client workers on `16..31`, 16 hfast workers on `0..15`.
- AF_XDP generic/SKB + copy, offloads disabled, fresh namespaces per trial.
- No simultaneous compilation or other benchmark runs during measurements.
- All measured trials and warmups passed the benchmark's response/error checks.
  All xdp-http dispatch-drop counters were zero.
- [Per-trial results and binary hashes](H2_OPTIMIZATION.json) retain both xdp-http
  samples and the shb controls. Full local logs are in
  `benchmark-results/h2-opt-{before,after}-{physical,smt}-r{1,2,3}/`.

These are WSL/veth measurements, not native-XDP or physical-NIC measurements.
The 16-worker result uses SMT. hfast's reuseport placement and scheduling can
change server utilization, and shb controls varied between runs; this is not a
claim that xdp-http is universally faster than shb.

To repeat a physical-profile invocation, preserve the baseline binary before
building the candidate, then use a distinct output directory for each run:

```sh
sudo /usr/local/sbin/xdp-http-dev compare --server hfast --protocol h2 \
  --parallel 32 --shb-batch-linger 1 --thread-counts 1,2,8 \
  --connection-counts 64 --duration 5 --repeats 1 \
  --client-cpus 17,19,21,23,24,26,28,30 --server-cpus 0,2,4,6,8,10,12,14 \
  --xdp /absolute/path/to/binary --output /absolute/path/to/new-results
```

For the SMT profile, use `--thread-counts 16`, client CPUs `16..31` and server
CPUs `0..15` as comma-separated lists. Repeat each profile three times per
binary in the alternating order described above.

## Validation

- `cargo fmt --check`; `cargo clippy --all-targets -- -D warnings`.
- `cargo test`: 294 passed, four opt-in interoperability tests ignored.
- The opt-in `hyper_h2_interoperability` test passed separately.
- `sudo -n /usr/local/sbin/xdp-http-dev smoke-h2`: all 16 cases passed,
  including fragmented headers, large bodies, trailers, resets and timeouts
  with one and two workers.
- New regression cases cover expiration with out-of-order completion and late
  responses, and outgoing HEADERS/CONTINUATION flags with and without an HPACK
  table-size update. Existing tests cover every transport split in a sequence
  of response frames.
