# Experimental bounded Huffman EOS checks

C497, 2026-12-04. Baseline: `99e2161023d143bf28954c6fe039be9ab3e1f851`.
Status: **AWAITING_PERFORMANCE_VALIDATION**. This is parser resource evidence,
not a verified throughput improvement. No performance PR or merge is justified
without stable own-baseline primary and independent throughput/latency results.

The shared HPACK/QPACK validator checks its absorbing invalid state after each
eight-byte block and after the tail. Both nibble transitions, EOS/padding errors,
callers and the 8,482-byte table are unchanged. Invalid strings examine at most
seven additional bytes within the supplied slice. There is no added allocation
or connection/stream state. The optimized diagnostic validator's machine code
grows from 248 to 1,250 bytes; table bounds checks remain enabled.

## Repeated resource measurements

Release, thin LTO, one codegen unit, rustc 1.100.0, identical settings and separate
Cargo target directories. Independent processes run baseline/candidate followed
by candidate/baseline. The probes compile the actual production parser sources;
input, status/output hashes and allocation counts are checked for equality.
Callgrind software instructions are not hardware cycles or whole-worker CPU.

Full QPACK `ResponseReader` feed/status/completion/reset cycles:

| Input | Responses per process | Instruction change |
|---|---:|---:|
| Static fields | 6,400 | +0.000% |
| Raw ignored field | 6,400 | +0.000% |
| Small Huffman field | 6,400 | -4.036% |
| Same response split in half | 6,400 | -2.199% |
| Same response split into bytes | 6,400 | -0.538% |
| Long Huffman field | 640 | -22.970% |
| Long raw control | 640 | +0.006% |
| Varied Huffman field | 640 | -22.752% |

Malformed early/late EOS cases produce zero completions and the same explicit
errors; their allocations also match. `ResponseReader` remains 64 bytes. Larger
raw controls can shift a few process instructions without entering the validator;
no raw-input or general-worker improvement is claimed.

Complete H2 `Client` request/response cycles include frame parsing, stream
lifecycle, flow-control output and every latency sample:

| Input | Responses per process | Instruction change |
|---|---:|---:|
| Static fields | 51,200 | +0.000% |
| Raw ignored field | 51,200 | +0.000% |
| Small Huffman field | 51,200 | -5.838% |
| Same headers across CONTINUATION | 51,200 | -4.160% |
| Byte-fragmented transport | 51,200 | -0.744% |
| Long Huffman field | 2,048 | -21.433% |
| Long raw control | 2,048 | -0.011% |
| Varied Huffman field | 2,048 | -22.372% |

The H2 probe checks identical output bytes/hashes, request/error counts, all
histogram samples and allocation/retention counts. A separate 24-process
early-EOS probe collects only `validate()` and its callees: instruction counts
stay identical for 16-byte, 32 KiB and 1 MiB inputs with the same EOS prefix.
This validates bounded rejection work, not a malformed-input throughput gain.

## Correctness and remaining gate

370 Rust tests pass in debug and release; formatting, strict Clippy and Rust 1.91
checks pass. Two new regression tests compare exact byte-loop errors at block,
tail and bit boundaries, exhaustive short encodings and long invalid suffixes.
An independent python-hpack 4.2.0 corpus agrees on all 66,049 cases; historical
python-hpack 4.1.0 digest tests also pass. Six opt-in protocol groups pass: H2
TCP/TLS interoperability, H2 malformed Huffman, H3 interoperability, QPACK
malformed Huffman, critical-stream closure and disruption. Two unrelated
external opt-ins remain unrun.

The local evidence directory is
`optimization-results/c497-huffman-block-eos-20261204/` in the preserved main
checkout: exact source/binary/wire identities, build/test logs, resource scripts,
raw Callgrind output, independent corpus, native guard receipts and CI results.
The installed shared smoke entry point is not candidate-selectable; native
guards use explicit binary overrides and branch CI uses the actual candidate.

Known WSL small-effect timing controls failed in earlier experiments. This
experiment does not rerun those controls or claim end-to-end speed, latency or
hardware-cache improvements from deterministic instruction counts.
