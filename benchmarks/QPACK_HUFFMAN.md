# QPACK ignored Huffman validation

Malformed ignored QPACK fields previously earned successful response counts and
latency samples. A pinned original client (ec43cb6) produced 14,170 false samples
across 30 AF_XDP malformed cases with one/two workers; eight valid controls also
passed. Independent python-hpack string and pylsqpack section decoders reject the
same bytes. The full peer request/QUIC STREAM/FIN ledger was independently audited.

The accepted HTTP/2 allocation-free validator is now shared with HTTP/3. Ignored
literal names and values, including static-name-reference values, require valid
codes and padding. Known encoded status/length names and numeric decoders keep
existing behavior. No measurement, transport, buffer or connection-state changes.
This is a correctness fix, with no throughput improvement claim.

Validation: 368 Rust tests in debug and release, strict all-target Clippy, fmt,
Rust 1.91, and independent H2/H3 peers pass. Eight focused unit tests include
seven failures on the original parser; they cover every transport split, a bad
last byte after 20 KB, reordered QUIC fragments and pending-request accounting.
The new exact-count QUIC test passes 28 cases per profile (40 valid samples,
69 expected errors, including four deliberate stalls). Six fixture/audit tests
and the existing 55 script and eight benchmark checks pass. Two external server
opt-ins remain unrun. The QPACK workflow requires actual-candidate AF_XDP cases
plus original false-success controls, including large/fragmented fields,
informational headers, trailers, mixed streams, resets, partial bodies and drain.

Two old tests encoded invalid ignored strings as successful controls. Invalid
inputs now have rejection assertions; a valid ignored field covers the success
path. The original failed tests were retained in the experiment record.

## Resource costs

56 separate resource processes compare complete response-parser cycles in both
orders, with identical valid input/output and 64 readers. Allocation calls,
allocated/retained bytes and completed responses match; live bytes return to zero.
ResponseReader remains 64 bytes, and both binaries contain one 8,482-byte table.
Callgrind software instructions below are not whole-worker CPU or throughput.
The original omitted validation of ignored strings, so required validation adds
work; the long Huffman case has 29,184 encoded bytes per response.

| Workload | Responses | Instruction change | Allocations (both) |
|---|---:|---:|---:|
| static | 6,400 | +0.210% | 1 |
| raw | 6,400 | +1.113% | 1 |
| small | 6,400 | +34.492% | 1 |
| split | 6,400 | +16.157% | 12801 |
| fragmented | 6,400 | +3.745% | 19201 |
| long | 640 | +42818.602% | 1 |
| raw-long | 640 | +0.668% | 1 |

The 24 fixed-counterpart native H1/H2/H3 guard processes preserve
22,768,743 xdp-http samples and 20,959,305 shb samples, with
8,001 explicit shb duration budgets and zero unexpected errors
or dispatch drops. Fixed shb981b216/hfast8629036; physical client CPUs17/19 and
server CPUs0/2/4/6, four server workers, one/two client workers and queues.
Fresh WSL/veth namespaces, generic/SKB XDP, copy mode, offloads disabled.
These guards are not a baseline-relative throughput comparison. Failed timing
controls were not retried. No physical-NIC or hardware-zero-copy claim.

Reproduce the independent regression suite after installing
`scripts/qpack-requirements.txt`:

```sh
XDP_HTTP_H3_PYTHON=.venv/bin/python cargo test --locked --release aioquic_qpack_huffman_validation -- --ignored --nocapture
sudo .venv/bin/python scripts/smoke_qpack.py --binary "$PWD/target/release/xdp-http" --output /tmp/qpack-candidate
```

The native script creates a fresh network namespace per case. Its `--baseline`
mode requires known original false successes and must not validate a candidate.
Local raw evidence: `optimization-results/c494-qpack-huffman-20261204/record.md`.
