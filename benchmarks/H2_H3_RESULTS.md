# HTTP/2 and HTTP/3: shb vs xdp-http

Measured 2026-11-22 against hfast on WSL/veth.

At 64 connections and 16 workers, shb reached 16.19 million RPS for H2 and
8.14 million RPS for H3; xdp-http reached 13.19 and 6.80 million RPS.
These were the highest medians observed for each tool/protocol in this sweep.
At only 16 connections, xdp-http was faster with eight or sixteen workers.
This is a fixed two-point connection sweep, not an exhaustive peak search.

## Method

- 13-byte response body; GET `/`; identical authority and no extra request headers.
- H2 uses cleartext prior knowledge. H3 uses QUIC v1 and TLS 1.3.
- 32 streams per connection: 512 or 2,048 configured concurrent requests in total. hfast H3 uses `--max-streams 32`.
- 5 seconds × three measured trials per configuration; median RPS. Separate one-second warmups.
- Execution order alternates by round. All 96 measured trials and 32 warmups passed validation.
- Zero reported request/connect errors; zero xdp-http dispatch drops; all completed responses were 200.
- shb uses `--batch-linger 1` (microsecond), rather than its 500 µs default; other batching choices remain default.
- Both client binaries and hfast were built in release mode before measurement.
- AF_XDP generic/SKB + copy; veth offloads disabled for both clients; fresh client/server network namespaces per trial.

## CPU allocation

Eight physical cores are reserved for each side. The 1/2/8-worker profile uses
server CPUs `0,2,4,6,8,10,12,14` and client pool `17,19,21,23,24,26,28,30`;
clients use the first N entries of that pool. The server stays at eight workers.
The 16-worker profile enables SMT on the same physical halves: server CPUs
`0..15`, client CPUs `16..31`, sixteen workers on each side.
xdp-http pins each worker; shb schedules its workers within the same allowed CPU set.
hfast worker affinities are remapped after initialization and checked again after each trial.

## Throughput

### HTTP/2

| Workers | Connections | shb RPS | xdp-http RPS | xdp-http / shb |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 2,799,900 | 1,990,020 | 0.71× |
| 1 | 64 | 2,453,583 | 2,298,736 | 0.94× |
| 2 | 16 | 4,940,526 | 3,384,782 | 0.69× |
| 2 | 64 | 4,862,256 | 4,218,059 | 0.87× |
| 8 | 16 | 5,027,033 | 6,373,909 | 1.27× |
| 8 | 64 | 15,602,264 | 11,293,529 | 0.72× |
| 16 | 16 | 3,593,961 | 4,992,456 | 1.39× |
| 16 | 64 | 16,191,022 | 13,185,279 | 0.81× |

### HTTP/3

| Workers | Connections | shb RPS | xdp-http RPS | xdp-http / shb |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 16 | 606,928 | 591,407 | 0.97× |
| 1 | 64 | 616,295 | 664,217 | 1.08× |
| 2 | 16 | 1,200,235 | 1,160,666 | 0.97× |
| 2 | 64 | 1,300,552 | 1,396,262 | 1.07× |
| 8 | 16 | 2,382,935 | 3,127,230 | 1.31× |
| 8 | 64 | 7,572,002 | 6,409,382 | 0.85× |
| 16 | 16 | 2,081,662 | 3,075,626 | 1.48× |
| 16 | 64 | 8,142,810 | 6,797,598 | 0.83× |

## Client CPU cost

CPU µs/completed request = summed client process/thread CPU seconds divided
by summed completions across the three trials. This excludes server CPU and
some softirq work, so it is not total system CPU cost.

| Protocol | Workers | Connections | shb CPU µs/request | xdp-http CPU µs/request |
| --- | ---: | ---: | ---: | ---: |
| H2 | 1 | 16 | 0.367 | 0.499 |
| H2 | 1 | 64 | 0.349 | 0.436 |
| H2 | 2 | 16 | 0.411 | 0.593 |
| H2 | 2 | 64 | 0.363 | 0.473 |
| H2 | 8 | 16 | 1.207 | 1.262 |
| H2 | 8 | 64 | 0.514 | 0.712 |
| H2 | 16 | 16 | 2.615 | 3.214 |
| H2 | 16 | 64 | 0.921 | 1.217 |
| H3 | 1 | 16 | 1.673 | 1.594 |
| H3 | 1 | 64 | 1.649 | 1.493 |
| H3 | 2 | 16 | 1.674 | 1.744 |
| H3 | 2 | 64 | 1.550 | 1.425 |
| H3 | 8 | 16 | 2.115 | 2.557 |
| H3 | 8 | 64 | 1.068 | 1.255 |
| H3 | 16 | 16 | 3.271 | 4.836 |
| H3 | 16 | 64 | 1.851 | 2.344 |

## Trial spread

Minimum–maximum RPS across the three measured trials (not a confidence interval).

| Protocol | Workers | Connections | shb RPS range | xdp-http RPS range |
| --- | ---: | ---: | --- | --- |
| H2 | 1 | 16 | 2,602,082–2,804,725 | 1,954,568–2,077,384 |
| H2 | 1 | 64 | 2,412,115–2,502,849 | 2,272,065–2,321,979 |
| H2 | 2 | 16 | 4,908,901–4,948,547 | 3,357,868–3,391,419 |
| H2 | 2 | 64 | 4,792,016–5,811,241 | 4,189,808–4,287,817 |
| H2 | 8 | 16 | 4,760,961–5,222,252 | 6,194,577–6,478,287 |
| H2 | 8 | 64 | 15,539,148–15,662,831 | 11,056,577–11,330,324 |
| H2 | 16 | 16 | 3,589,689–3,601,314 | 4,955,680–5,012,468 |
| H2 | 16 | 64 | 15,057,949–16,272,099 | 13,006,323–13,243,748 |
| H3 | 1 | 16 | 549,414–641,140 | 585,887–707,353 |
| H3 | 1 | 64 | 559,718–624,759 | 644,590–686,225 |
| H3 | 2 | 16 | 1,186,617–1,213,251 | 1,098,067–1,188,818 |
| H3 | 2 | 64 | 1,230,179–1,338,478 | 1,385,797–1,415,547 |
| H3 | 8 | 16 | 2,377,536–2,464,350 | 3,102,386–3,150,063 |
| H3 | 8 | 64 | 7,475,490–7,608,222 | 6,294,461–6,431,080 |
| H3 | 16 | 16 | 1,939,420–2,117,911 | 3,014,889–3,850,563 |
| H3 | 16 | 64 | 7,446,656–8,365,932 | 6,612,986–6,844,002 |

## Interpretation and limits

- At 64 connections, shb led H2 at every worker count, and H3 at eight/sixteen workers. xdp-http led H3 by about 7–8% at one/two workers.
- At 16 connections, xdp-http led at eight/sixteen workers in both protocols, but used more client CPU per completed request in those cases.
- Three short trials do not establish statistical significance or universal rankings. Some H3 samples varied substantially; inspect the ranges above.
- Server utilization is not necessarily even. hfast TCP uses CPU-modulo reuseport; UDP uses source-address/port hashing. Fresh namespaces and source ports may change UDP load balance.
- Both clients skip certificate chain/name checks for hfast’s self-signed certificate. shb also skips handshake signatures; xdp-http still verifies them. Both perform full handshakes without resumption.
- QUIC implementations share shb ancestry. Results include different I/O, stream scheduling, buffering and packet-dispatch behavior, not just kernel bypass.
- RPS includes startup and final drain as reported by each tool. Latency start points differ; raw p50/p99 values are retained but are not used to claim latency superiority.
- These results do not measure native XDP, hardware zero-copy, physical NICs, large response bodies or remote-network RTT.

## Reproduction

For each protocol (`h2` and `h3`), run both profiles:

```sh
sudo -n /usr/local/sbin/xdp-http-dev compare --server hfast --protocol h2 \
  --parallel 32 --shb-batch-linger 1 --duration 5 --repeats 3 \
  --thread-counts 1,2,8 --connection-counts 16,64 \
  --client-cpus 17,19,21,23,24,26,28,30 --server-cpus 0,2,4,6,8,10,12,14

sudo -n /usr/local/sbin/xdp-http-dev compare --server hfast --protocol h2 \
  --parallel 32 --shb-batch-linger 1 --duration 5 --repeats 3 \
  --thread-counts 16 --connection-counts 16,64 \
  --client-cpus 16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31 \
  --server-cpus 0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15
```

CPU IDs are specific to this host. The commands above omit `--continue-on-error`
to stop on failures; the recorded runs used it, with no rejected trials.

## Local artifacts

- `benchmark-results/h2-physical-20261122-154758`
- `benchmark-results/h2-smt-20261122-154758`
- `benchmark-results/h3-physical-20261122-154758`
- `benchmark-results/h3-smt-20261122-154758`

Each result directory retains per-trial commands, stdout/stderr, server affinity,
per-thread server CPU time, JSON results and binary SHA-256 hashes. Metadata
records the repositories’ HEADs and local diffs. shb and hfast had pre-existing
local modifications, which were preserved; this compares those built working
trees, not pristine release tags. Benchmark artifacts are git-ignored.
