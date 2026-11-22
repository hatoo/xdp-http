# Benchmark analysis

Results from a user-run benchmark: HTTP/1.1 keep-alive, a 5-byte response, nginx,
one client CPU, and three five-second trials. Each column shows the median of
three measurements.

| Connections | shb RPS | xdp-http RPS | xdp / shb | shb p99 µs | xdp p99 µs | shb CPU seconds | xdp CPU seconds |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10,000 | 16,244 | 1.62× | 194 | 119 | 2.32 | 5.02 |
| 16 | 85,630 | 101,509 | 1.19× | 548 | 322 | 5.01 | 5.02 |
| 64 | 91,787 | 134,670 | 1.47× | 1,539 | 1,290 | 4.98 | 5.00 |
| 256 | 80,323 | 140,686 | 1.75× | 6,168 | 3,399 | 4.99 | 5.01 |

Under these conditions, xdp-http achieved higher RPS at every connection count.
At one connection, xdp-http used almost a full CPU core through busy-polling,
while shb consumed about half as much CPU time. This is therefore not a comparison
at equal CPU consumption. At 16 connections and above, both clients consumed
approximately five CPU seconds per trial.

The measurements used WSL/veth, generic/SKB + copy mode, and disabled offloads
for both tools. They do not establish relative performance on physical NICs,
with native XDP or zero-copy, with default offload settings, or across multiple
cores. Latencies are each tool's reported values and may differ in their
measurement definitions. Server load and total softirq CPU usage were not
measured, so these results alone do not establish the cause of the performance gap.

shb was built in release mode from a working tree with uncommitted changes.
The benchmark script is [compare.py](compare.py). At measurement time, shb's git
HEAD was `e62fec25144ebb96ca3e25982025cb55f74160d1`, with an uncommitted change
that preallocates the file descriptor table. Raw logs are not included in the
public repository.
