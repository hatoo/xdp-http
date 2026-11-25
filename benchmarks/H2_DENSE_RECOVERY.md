# Recover dense H2 storage after a sparse window drains

Measured 2026-11-25 on WSL/veth. Baseline `9c9213e`;
production candidate `87cc3c3`. A held old response can make
live stream IDs sparse. Previously the ordered tree remained selected for the
connection's lifetime. On the next insertion after that tree empties, the candidate
restores a small reusable dense deque. No live entries move; all request counts,
errors, timestamps, latency samples, protocol checks and storage bounds remain.

## Scoped throughput result

A qualified fixed peer induces one sparse phase and a provable empty drain, then
serves ordinary requests. The independent reverse-order confirmation gives median
paired gains of **18.65% with one worker** and **19.18% with two workers**. All
12 target-workload pairs across the two campaigns are positive (range
13.66–40.58%). This is a
result for recovery after a transient sparse phase, not a general H2 throughput
claim. It does not apply to H1/H3 or establish physical-NIC/zero-copy performance.

| Campaign | Workers | Baseline median RPS | Candidate median RPS | Median paired RPS change | Median paired p99 change |
| --- | ---: | ---: | ---: | ---: | ---: |
| primary | 1 | 2,608,704 | 3,142,547 | +22.43% | -13.67% |
| primary | 2 | 4,785,923 | 5,477,680 | +20.05% | -11.44% |
| confirmation | 1 | 2,612,581 | 3,059,334 | +18.65% | -5.65% |
| confirmation | 2 | 4,768,365 | 5,740,857 | +19.18% | -9.13% |
| dense | 1 | 3,267,966 | 3,152,794 | -4.23% | +6.11% |
| dense | 2 | 5,539,793 | 5,767,917 | +4.12% | -5.74% |
| dense-confirmation | 1 | 3,267,187 | 3,277,972 | -0.24% | +3.16% |
| dense-confirmation | 2 | 6,015,437 | 6,011,961 | -0.08% | -3.34% |

Paired percentage medians differ from ratios of the displayed RPS medians.
The dense campaign uses ordinary hfast and is a separate guard, never pooled with
the target workload. Its first one-worker campaign was slower in all three
pairs (median -4.23%), so publication was held for one reverse-order confirmation.
That confirmation was near unchanged: -0.24%/-0.08% for one/two workers, with
one-worker pairs -1.56% to +0.33%. The earlier slowdown did not reproduce at its
original magnitude. The results do not establish exact zero overhead. All dense results and control variation are retained in
[the compact per-trial data](H2_DENSE_RECOVERY.json). Fixed shb median paired
changes for one/two workers were primary: -6.05%/-7.68%; confirmation: +0.36%/-3.62%; dense: +6.43%/-2.44%; dense-confirmation: -0.93%/-0.07%. The primary shb campaign includes
a -30.02% one-worker outlier. No samples were removed. Reverse confirmation has
much narrower controls, while every xdp confirmation pair still improves by at least
14.50%. Two of twelve target pairs have worse p99 (+4.29% and +7.43%); median p99
improves in both target campaigns. No universal tail-latency claim is made.

## Workload and exposure proof

- xdp-http release rustc 1.100.0, thin LTO and one codegen unit; immutable binaries and
  separate build targets. Existing C450 runtime was not rebuilt or altered.
- H2 cleartext prior knowledge, 13-byte `Hello, World!`, GET `/`, no extra headers,
  64 connections and 32 streams each; fixed shb batch linger 1 microsecond.
- One/two client workers on CPUs 17/19; eight fixed server workers on
  0,2,4,6,8,10,12,14. Disjoint physical cores; one/two AF_XDP queues.
- Fresh client/server namespaces per trial, generic/SKB XDP with copy mode,
  offloads disabled. No local compilation or competing benchmarks during timing.
- Independent one-second warmups and five-second measurements. Primary AB/BA/AB,
  independent confirmation BA/AB/BA; dense guard AB/BA/AB and one reverse-order confirmation. No affinity or A/A retries.
- 1,213,137,562 xdp and 1,079,992,288 fixed-shb explicit latency samples
  across all 192 timed/warmup runs reconcile exactly, including final response
  drains. Zero unexpected request/connect errors, timeouts or dispatch drops.
  Per-worker completions, forwarding counters, CPU placement and every binary
  hash are retained. Client CPU seconds exclude some softirq and server work.

The test-only peer comes from hfast
[`a224d06`](https://github.com/hatoo/hfast/commit/a224d0630f3777d2f442e776ff11c3547bcf9dca).
Its builder archives default `d66a790`, preserving all production files. It holds
only the first response body across 96 later requests, advertises zero concurrent
streams, distinguishes the corresponding SETTINGS ACK, finishes all bodies under
normal flow control, then requires a matching unique PING ACK before restoring
the normal limit. The held body stays outside the sorted pending-response queue.
The 32-byte gate is bounded to 1024 pre-barrier requests; it adds no clock or log
calls to the timed peer. Both clients use exactly the same frozen peer binary.

Separate diagnostic clients proved all 512 observed connection lifetimes followed
promotion -> empty drain -> PING with zero active streams and zero concurrency ->
resumption. Every baseline remained sparse; every C450 connection recovered dense
storage. These diagnostic timings are excluded. Independent hyper-h2 checked
normal/fragmented/partial responses, reset, timeout and GOAWAY at one/two server
workers; its own stream count and complete-body ledger were zero at the PING.
The ordinary ungated server fails this oracle, as expected.

## Correctness and bounded tradeoffs

C450's existing 319 debug/release tests, strict Clippy, formatting, four independent
protocol groups and 96 actual-candidate AF_XDP cases pass. The latter include
1/2-worker normal, fragmented, large, reset, timeout, truncated and partial-body
cases with exact latency accounting (587,634 samples; expected negative errors
kept separate). All five original candidate workflows passed at `87cc3c3`.

The fixture adds ten focused gate tests; 458 debug/release tests pass. Its original
72-byte production layout assertion is independently retained; the generated
fixture checks its exact 104-byte connection layout. Production Clippy and fmt
pass. Hosted fixture CI passed at `a224d06`; the digest-verified artifact binds
82 identical local/hosted source files and twelve matching interoperability cases.
Initial harness/layout failures remain recorded locally and were repaired without
changing the candidate or disabling a test.

Source-bound C450 full H2 cycle audits include construction, sparse promotion,
complete response validation, recovery, normal cohorts and destruction. At width32
and 1460-byte chunks, allocation calls fall 1056->36 and simulated instructions
31.592%. Ordinary dense and continuously sparse controls cost about 0.2% more
simulated instructions; these are not native throughput measurements. Tiny width2
repeated transitions allocate more (10->104), and recovered storage can retain
more bytes than an empty tree while remaining bounded. Native continuously sparse
traffic was not timed; the still-sparse guard is the recorded deterministic audit.

Full raw evidence: `optimization-results/c450-h2-dense-recovery-20261125/` and
`optimization-results/c451-h2-drain-peer-20261125/`; native runner output is under
`benchmark-results/c451-h2-*`. JSON records all measured trials, controls, hashes
and source revisions. No candidate is compared to a different peer or workload
as an optimization gain.
