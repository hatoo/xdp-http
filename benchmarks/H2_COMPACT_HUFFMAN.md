# Compact ignored-Huffman validation (C492)

**Experimental: awaiting performance validation.** These are deterministic
resource measurements, not an accepted throughput or latency improvement.
Baseline: `ec43cb60d0d064895d816d8f8132dd6de1fc8a5d` (current main, 2026-12-04).

The validator merges equivalent subtrees at compile time, keeping padding
acceptance, root and absorbing EOS distinct. This reduces 257 states to 51 and
allows one u8 transition per byte instead of two u16 nibble transitions. The
construction is adapted from shb `69a5aca`; existing MIT attribution is retained.
Every input byte, error classification and response/accounting check is retained.

## Complete-response resource comparison

Independent baseline/candidate probes use the production H2 client and identical
requests, field sections, complete 13-byte bodies, and 32 streams per connection.
Sixteen complete connections each run 100 short-response rounds or four large-
response rounds. Every response contributes one sample at the same synthetic
77 microsecond latency. The fragmented case feeds each transport byte separately.

Rust 1.100.0, release, thin LTO, one codegen unit, separate Cargo target directories,
immutable binaries. Two independent reversed process orders, separate allocation
and Callgrind executables: 64 processes in total. This includes initialization,
frame construction, parsing, full completion, histogram recording and final drain.

| Workload | Responses per process | Instructions |
| --- | ---: | ---: |
| Static fields | 51,200 | -0.264% |
| Raw fields | 51,200 | -0.178% |
| Small Huffman fields | 51,200 | -14.759% |
| Small Huffman with CONTINUATION | 51,200 | -10.518% |
| One-byte transport fragments | 51,200 | -1.880% |
| Long Huffman fields | 2,048 | -39.212% |
| Long raw fields | 2,048 | -0.005% |
| Varied ASCII/obs-text Huffman fields | 2,048 | -40.954% |

Wire/output hashes, completions, samples, allocations and requested/live bytes
match in every comparison. Live allocation bytes return to zero. Client size
remains 176 bytes; shared read-only table storage grows 8,482 → 13,107 bytes
(+4,625 bytes). Instruction repeats agree exactly except a six-instruction
difference in one fragmented candidate process. Tiny static/raw differences are
not treated as improvements.

The larger table has cache costs. Simulated D1 read/write misses for varied
fields rise 262,856/256,968 → 290,604/260,312; long-field misses rise
1,237,925/859,552 → 1,253,289/863,430. The cache model uses 32 KiB, eight-way
I1/D1 and 8 MiB, sixteen-way LL, with 64-byte lines. These are modeled counts,
not hardware cache counters, RSS, throughput or latency measurements.

## Correctness and remaining acceptance

362 ordinary tests pass in both debug and release. The two new tests cover all
65,792 original-state/byte transitions, acceptance/EOS equivalence and error
classification. Existing code-pair, exhaustive short-input and random long-input
Python HPACK oracles, malformed literals, transport/header splits, long fields,
retired/reset streams and full-response tests remain enabled.

Formatting, strict all-target Clippy, Rust 1.91 checks, seven Python H2 fixture
tests, 55 script tests and eight benchmark-script tests pass. Independent H2
interoperability and the 44-case Huffman peer pass in both profiles; each Huffman
run preserves 34 valid samples and accounts 142 expected errors. Three independent
H3 interoperability/disruption groups pass in release. Two existing external
server opt-ins remain unrun and are not counted as passes.

The frozen candidate also passes 24 native H1/H2/H3 guard processes, including
separate warmups: 24,961,308 xdp-http and 21,924,138 fixed-shb samples, 8,394
explicit unresolved shb duration budgets, zero unexpected errors or dispatch
drops, and 926,607 cross-worker forwarded packets. These are correctness guards,
not before/after speed measurements. Fixed counterparts are shb `0d84177` and
hfast `8629036`; one/two client workers and queues use physical CPUs 17/19,
with four server workers on disjoint CPUs 0/2/4/6. Fresh WSL/veth namespaces,
generic/SKB XDP, copy mode, offloads disabled; not physical-NIC or zero-copy data.
The installed comparison runner received explicit immutable binary paths.
Its shared smoke dispatcher cannot select this worktree and was not used.

Recent WSL identical-binary controls failed; this experiment does not retry them
or claim end-to-end acceptance. Required remaining verification: matching own-
baseline throughput and latency against the frozen C491 Huffman server fixtures,
passing controls on a stable environment, and independent confirmation exceeding
measurement uncertainty. Preserve request counts, every latency sample, final
drain, zero unexpected errors and dispatch drops, fixed disjoint CPU pools, and
the configured batching behavior. Do not submit or merge as a verified performance
improvement based only on these resource results.

Local evidence and reproducible resource scripts:
`optimization-results/c492-h2-compact-huffman-20261204/` (`record.md`,
`prepare-resources.py`, `measure-resources.py`, `cycle-summary.json`,
`candidate-binding.json`, `checks.json`, `peer-summary.json`). Raw artifacts
remain outside version control. Configured branch CI supplies additional native
AF_XDP evidence tied to its exact source revision and binary hash.
