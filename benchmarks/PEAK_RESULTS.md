# Peak throughput with equal physical-core budgets

Measured on 2026-11-22 with hfast serving HTTP/1.1 keep-alive responses containing 13 bytes. The machine exposes 16 physical cores and 32 logical CPUs. hfast owns physical cores 0–7; clients own cores 8–15. No SMT sibling is shared between the two sides.

## Confirmed best tested configuration

Both tools selected 16 workers and 1024 total connections. Each side uses both SMT siblings of its eight physical cores. The selected configuration was measured again for 15 seconds, three times per tool.

| Tool | Median RPS | Minimum–maximum RPS | Median reported p99 |
| --- | ---: | ---: | ---: |
| shb | 1,567,962 | 1,490,998–1,574,371 | 1.453 ms |
| xdp-http | 1,859,103 | 1,647,371–1,882,020 | 1.325 ms |

xdp-http's confirmed median throughput was **1.19× (18.6% higher)** than shb's. Its fastest individual confirmation trial reached 1,882,020 RPS; the median above is the primary result.

## Connection sweep

Each entry is the median of three five-second trials. Warmups are excluded. Eight-worker layouts use one logical CPU per physical core; 16-worker layouts also use SMT. The server worker count matches the client worker count.

| Workers per side | Total connections | shb RPS | xdp-http RPS | xdp / shb |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 64 | 820,174 | 1,091,016 | 1.33× |
| 8 | 256 | 913,248 | 1,216,829 | 1.33× |
| 8 | 1024 | 913,469 | 1,232,741 | 1.35× |
| 8 | 4096 | 842,976 | 1,087,281 | 1.29× |
| 8 | 8192 | 778,859 | 891,631 | 1.14× |
| 16 | 64 | 1,016,245 | 1,261,947 | 1.24× |
| 16 | 256 | 1,380,065 | 1,740,878 | 1.26× |
| 16 | 1024 | 1,546,441 | 1,791,106 | 1.16× |
| 16 | 4096 | 1,362,198 | 1,604,149 | 1.18× |
| 16 | 8192 | 1,108,473 | 1,364,510 | 1.23× |

At 1024 connections, enabling SMT increased the five-second sweep median by:

- shb: 1.69× (69.3%).
- xdp: 1.45× (45.3%).

Both layouts peaked at 1024 connections among the tested counts. Increasing concurrency to 4096 or 8192 reduced throughput. The 15-second confirmation and five-second sweep are separate measurements; compare SMT scaling using the sweep values at equal durations.

## Validity and CPU use

All 66 measured trials were accepted (30 physical-core sweep, 30 SMT sweep, and six confirmation trials). Raw output checks found zero client request errors, connection errors, and xdp-http forwarding drops, including warmups. No failures.json files were produced.

| Tool | Client CPU seconds, median | hfast CPU seconds, median |
| --- | ---: | ---: |
| shb | 229.61 | 231.44 |
| xdp | 234.31 | 226.51 |

These CPU times cover the 15-second confirmation runs. Both sides consume most of their available logical CPU time. They do not isolate the limiting component: server capacity, veth/softirq processing, and client execution can all affect the result. Process CPU time excludes some softirq work.

## Scope and reproduction

- WSL2 and veth; generic/SKB + copy AF_XDP; checksum, segmentation, and GRO offloads disabled for both clients.
- Fresh namespaces and veth pairs for every trial. Same physical-core budgets and allowed client CPU masks for both tools; xdp-http additionally pins individual workers.
- Client CPU representatives cover every hfast CPU-modulo reuseport bucket. Server affinity is checked and per-worker CPU use is recorded.
- Reported latency definitions may differ. CPU affinity does not isolate unrelated host work or the Windows scheduler.
- This is the highest confirmed median within the tested grid, not proof of a global maximum or a prediction for native XDP, zero-copy, or physical NICs.

```sh
sudo python3 benchmarks/peak.py
```

Local raw results: `benchmark-results/peak-20261122-145846/`. Raw logs and metadata are excluded from version control.
