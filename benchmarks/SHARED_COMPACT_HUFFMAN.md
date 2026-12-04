# Experimental shared Huffman byte transitions (C495)

Baseline: `99e2161023d143bf28954c6fe039be9ab3e1f851`, including required ignored
QPACK Huffman validation. This candidate is **AWAITING_PERFORMANCE_VALIDATION**.
The measurements below do not establish an end-to-end throughput improvement.

The shared HPACK/QPACK validator discards decoded symbol identities. Equivalent
subtrees can therefore share a state when their outgoing transitions and padding
acceptance match. Compile-time compaction reduces 257 states to 51; byte
transitions replace two dependent nibble lookups with one lookup per input byte.
Construction is adapted from shb `69a5aca` and xdp-http C492, neither of which is
an accepted performance result. This candidate starts from the correct current
default, rather than stacking on those experimental branches.

Root transitions, EOS rejection, incomplete-code/padding errors and empty strings
remain equivalent. The runtime change is confined to `src/huffman.rs`; numeric
header decoding, response completion, all latency samples, limits, transport and
frame ownership are unchanged. There are no new per-connection fields or heap
allocations. The single shared read-only table grows from 8,482 to 13,107 bytes.

## Correctness

- 370 Rust tests pass in debug and release, including two new tests covering all
  257 original states × 256 next bytes and distinguishing EOS from bad padding.
  Existing tests cover every code pair/padding boundary, every zero-to-two-byte
  string and 16,384 longer strings against independent python-hpack digests.
- Formatting, strict all-target Clippy and Rust 1.91 checks pass.
- Independent H2, H2 Huffman, H3, QPACK Huffman, critical-stream closure and
  disrupted critical-stream interoperability tests pass in release mode. Two
  unrelated optional external tests were not run.
- Six Python QPACK audit tests, seven H2 fixture tests, 55 script tests and eight
  benchmark-script tests pass.
- Twenty-four native H1/H2/H3 guard processes reconcile 24,454,839 xdp-http and
  22,095,450 shb samples, with zero unexpected errors or dispatch drops. shb's
  7,898 unresolved duration budgets remain explicitly accounted for.

Candidate-specific hosted AF_XDP malformed/partial/reset/timeout/large-message
checks are required before acceptance. The installed local smoke entry point is
tied to the user's checkout and cannot select this worktree. Local comparisons
use explicit frozen binary paths; they do not substitute for those smoke cases.

## Parser resource measurements

Rust 1.100.0, release ThinLTO, one codegen unit; separate targets and immutable
baseline/candidate binaries. Two reversed AB/BA rounds measure complete production
`ResponseReader` feed/status/completion/drop cycles across 64 readers. Allocation
counters and Callgrind instructions use separate binaries; all compared input
bytes, response counts, status hashes and retained bytes are equal.

| Input | Responses per process | Instructions | Allocation calls, both |
|---|---:|---:|---:|
| Static fields | 6,400 | -0.055% | 1 |
| Raw literal | 6,400 | -0.311% | 1 |
| Small Huffman literal | 6,400 | -9.839% | 1 |
| Small literal split in half | 6,400 | -5.337% | 12,801 |
| Small literal fed one byte at a time | 6,400 | -1.385% | 19,201 |
| 29,184-byte encoded Huffman value | 640 | -36.757% | 1 |
| Raw long control | 640 | -0.272% | 1 |
| Varied Huffman values | 640 | -36.433% | 1 |

The first campaign comprises 64 processes. Reader size remains 64 bytes, all
reader allocations are freed after the cycle, and neither allocation calls nor
allocated bytes improve. These are software instruction counts, not CPU cycles,
hardware cache measurements, latency or throughput.

Two additional fixed H3 response fixtures have 42/244 wire bytes and 14/214
encoded Huffman bytes respectively. An independent aioquic/pylsqpack client
checks exact headers, body, stream bytes, FINs and 512 responses across one/two
server workers and ordinary/16-byte initial stream-credit cases. Untimed
instrumented actual AF_XDP workers confirm exactly one validator call and the
expected 14/214 input bytes per fully accounted response.

Sixteen additional reversed-order parser processes using those exact wires show
-10.346%/-30.780% instructions. Modeled D1 read misses change 2,111→2,112 and
2,108→2,123 (32 KiB, 8-way, 64-byte lines; modeled last-level cache 8 MiB/16-way).
The larger table can increase cache pressure; synthetic savings must not be
projected directly onto the complete worker.

## Throughput acceptance remains separate

The fixed server comes from hfast `8629036` with only its constant response
replaced. Its production recovery offsets require the response to be under
255 bytes. A near-32 KiB response cannot be produced by a response-only fixture;
large-message coverage instead uses the independent peer and parser harness.
No server transport modification is included in this experiment.

A new H3 campaign uses the 244-byte response, 64 connections × 32 streams, a
fixed shb `981b216` control, ten-second trials and one-second warmups. Both
clients use the same response, headers and batching options in every comparison.
Client physical CPUs 17/19 and four server workers on 0/2/4/6 are disjoint;
fresh WSL/veth namespaces use generic/SKB XDP, copy mode and disabled offloads.
These are not physical-NIC or hardware-zero-copy results.

Before candidate timing, three identical-baseline AB/BA pairs must have an
absolute median difference ≤1.5% and every pair ≤3%. A failed campaign stops;
unchanged H2 controls are not retried. Acceptance requires a reproducible own-
baseline gain exceeding uncertainty and independent confirmation, with preserved
accounting and latency behavior. No performance PR or merge is justified by
the parser measurements alone.

Local reproducible harnesses, frozen binaries, source/wire digests, all commands,
raw measurements and further status are retained under
`optimization-results/c495-shared-huffman-20261204/`. Large raw artifacts are
intentionally not committed.
