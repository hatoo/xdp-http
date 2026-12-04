# C488: validate the deferred C484 assembly candidate

This harness compares xdp-http `b8bb52686107ffcbd782d9421dff4507f0ff1809`
with the existing C484 candidate `f5f9df4f84cf0a57e319986e0488a79c69daf8b2`.
It makes no performance claim. C484 remains experimental until reliable paired
throughput, tail latency, memory, ordinary-path controls and an independent
hosted invocation support acceptance. Prior deterministic allocation/instruction
results alone do not establish an end-to-end gain.

`build_h2_assembly.py` builds exact revisions with Rust 1.100.0, locked dependency
sets, separate Cargo targets and unchanged release profiles. It freezes executable
copies, saves SHA256s and patches, and checks each actual fixture with hyper-h2
and an independent HPACK/frame ledger. The server is pinned hfast `8629036`
(MIT licensed); its runtime changes are generated only in disposable worktrees.
shb `dc01457` is a fixed, separately reported control. No shared runner changes
are needed.

The hfast pin is the protected squash merge of original tested `d257e30`, with
the exact same source tree and H2 file SHA. The original PR branch was removed
after merging; a clean clone cannot rely on fetching that unreferenced parent.
All build pins are checked before compiling.

The response fixtures preserve the original 200 status, 13-byte `Hello, World!`
body, content-length, content-type, DATA/END_STREAM and credit handling:

| Mode | Header block | Serialization |
| --- | --- | --- |
| whole | Original 17-byte fields | Original whole HEADERS |
| small | Original 17-byte fields | 8-byte HEADERS + CONTINUATION |
| near-limit | 32,760 bytes, including a never-indexed `x-pad` | HEADERS + two CONTINUATION frames |
| alternating | Small/near-limit on alternating stream IDs | Corresponding fragmented form |

An initial HPACK table-size update adds one byte when the peer requests table
capacity zero. The near-limit fixture leaves room for that update. The peer checks
one/two server workers, default/zero table settings, ordinary/five-byte initial
stream credit, 32 complete responses, and a PING fence after drain. It checks
actual frame counts, legal frame lengths, assembled bounds, fields and body bytes.
These fixtures are test infrastructure, not hfast optimizations.

`h2_assembly_bench.py` reuses the existing namespace and affinity machinery from
`compare.py`, with an additional strict sample/accounting audit. Every trial uses
fresh client/server network namespaces, generic/SKB XDP and copy mode on veth,
and disables tx/tso/gso/gro offloads. CPU pools use distinct visible physical
cores by default; one/two client workers run only if topology supports disjoint placement.
The server uses a fixed one/two-worker pool throughout. Queue count matches client
workers; cross-worker forwarding and drops are retained. Softirq work is not pinned;
per-CPU snapshots are retained, and client CPU time excludes server/softirq work.

The first hosted runner exposed only CPUs0/1 on one visible core; its peer tests
passed, but the physical-core preflight correctly prevented any timing. The
hosted workflow now explicitly selects `--allow-smt`, allowing one client and
one server worker on separate logical siblings when there is only one visible
core. Metadata records physical-core sharing and the skipped two-worker case.
This is an SMT/veth experiment, not separate-core throughput. Available distinct
cores remain preferred, and control/acceptance thresholds do not change.

All builds and peer checks finish before any timing. Both clients receive GET `/`
with unchanged request headers, 64 connections, 32 streams per connection,
unchanged latency collection and a fixed response fixture per comparison. shb
uses its existing one-microsecond batch-linger control. Its explicit unresolved
duration budget is reported separately. xdp must fully drain every started request
and produce exactly one recorded histogram sample per completion, including each
worker's counts; unexpected errors/timeouts/drops reject the trial.

Short actual-client guards cover all modes before timing controls. Each worker
configuration then runs baseline-vs-identical-baseline AB/BA/AB controls with
one-second warmups and five-second trials. The predeclared control gate requires
absolute median paired variation <=1.5% and every pair <=3%. A failed control
stops the campaign without automatic retries or a performance classification.
Passing controls permit own-baseline AB/BA/AB comparisons in each fixture mode,
with shb before/after controls. Incomplete/duplicate pairs are never ranked.
An independent second hosted invocation is still required. A 3% engineering
threshold is not a statistical-significance test.

Results retain every raw output, command, affinity, trial specification, sample
ledger, GNU time client peak RSS/user/system time and source/binary identity.
Maximum RSS is whole-process peak memory, not assembly capacity; C484 can retain
up to 32 KiB per connection, and AF_XDP memory can dominate this metric. Latency
percentiles and memory deltas are reported without silently approving tradeoffs.
No script automatically accepts, publishes or merges an optimization.

The dedicated workflow runs only on the C488 validation branch. To reproduce on
a privileged Linux host with the documented native build dependencies installed:

```sh
python -m venv .venv
.venv/bin/pip install -r scripts/h2-requirements.txt
.venv/bin/python -m unittest discover -s benchmarks -p 'test_h2_assembly.py' -v
.venv/bin/python benchmarks/build_h2_assembly.py --workspace /tmp/c488-build --xdp-repository "$PWD"
sudo .venv/bin/python benchmarks/h2_assembly_bench.py \
  --baseline /tmp/c488-build/bin/xdp-A --candidate /tmp/c488-build/bin/xdp-B \
  --shb /tmp/c488-build/bin/shb --server-dir /tmp/c488-build/bin \
  --output /tmp/c488-results --duration 5
```

Use new output/build paths for each invocation. The build script refuses to
overwrite an existing directory or patch an unexpected hfast source. A privileged
test that cannot run is a limitation, never a passing test. Hosted veth results
are not physical-NIC or hardware-zero-copy results.
