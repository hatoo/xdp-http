# hfast benchmark results

Measured on 2026-11-22 using the user-run comparison script. HTTP/1.1 keep-alive, 13-byte responses, five seconds per trial, three measured trials per configuration. Warmups are excluded. Each table entry is a median across the three trials.

| Workers | Connections | shb RPS | xdp-http RPS | xdp / shb | shb p99 (µs) | xdp p99 (µs) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 11,453 | 18,636 | 1.63× | 154 | 122 |
| 1 | 16 | 155,382 | 200,357 | 1.29× | 284 | 219 |
| 1 | 64 | 161,583 | 205,889 | 1.27× | 840 | 664 |
| 1 | 256 | 159,354 | 209,823 | 1.32× | 2,466 | 1,675 |
| 2 | 16 | 279,543 | 345,454 | 1.24× | 166 | 125 |
| 2 | 64 | 308,062 | 409,525 | 1.33× | 493 | 328 |
| 2 | 256 | 320,526 | 413,529 | 1.29× | 1,564 | 1,124 |

## Scaling at the same total connection count

| Connections | shb: 2 / 1 workers | xdp-http: 2 / 1 workers |
| ---: | ---: | ---: |
| 16 | 1.80× | 1.72× |
| 64 | 1.91× | 1.99× |
| 256 | 2.01× | 1.97× |

xdp-http achieved higher RPS in every measured configuration. At 64 and 256 total connections, moving from one to two workers nearly doubled xdp-http throughput. This is end-to-end scaling under the tested topology, not an isolated measurement of userspace worker efficiency.

## CPU usage

| Workers | Connections | shb client CPU s | xdp client CPU s | hfast CPU s with shb | hfast CPU s with xdp |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 2.47 | 5.02 | 2.42 | 1.98 |
| 1 | 256 | 4.93 | 5.02 | 4.78 | 4.90 |
| 2 | 256 | 9.50 | 10.02 | 9.76 | 9.79 |

At one connection, xdp-http busy-polls for approximately a full CPU core while shb consumes about half that CPU time. The RPS comparison is not at equal CPU consumption. At higher concurrency, both clients approach their available CPU budgets. hfast consumes approximately one core with one client worker and two cores with two client workers, despite having four server workers. Its CPU-modulo reuseport steering may concentrate work; total server CPU time does not establish per-worker utilization or rule out a server bottleneck.

## Conditions and limits

- WSL2/veth, generic/SKB + copy; checksum, segmentation, and GRO offloads disabled for both clients.
- Client CPU pool: 8,10; hfast workers pinned to 0,2,4,6 after verifying their startup affinity. HTTP/3 disabled.
- Both clients use the same allowed CPU mask and worker count. xdp-http pins individual workers; shb uses OS scheduling within that mask.
- Fresh client/server network namespaces and veth pairs per trial. The veth queue count equals the client worker count.
- Successful completion of the benchmark means the script accepted every measured run: no client request/connection errors, no xdp-http forwarding drops, and progress from every xdp-http worker.
- Reported latency definitions may differ. Process CPU times exclude some softirq work.
- These results do not establish physical-NIC, native-XDP, zero-copy, or default-offload performance.

## Reproduction

From the xdp-http repository root, after building all three release binaries:

```sh
sudo python3 benchmarks/compare.py --server hfast
```

Source revisions at measurement time:

- shb: `e62fec25144ebb96ca3e25982025cb55f74160d1` (working tree contained changes)
- xdp: `68e860352e3cf95e6a970094927f16b3c888bab8`
- hfast: `6f7d454f695b0a3d6996663d87fd67bdbd604532` (working tree contained changes)

Binary SHA256 hashes:

| Binary | SHA256 |
| --- | --- |
| shb | `54863743de3bf8f24850d1b6347a25b7e020bddb1961a3a231fdbc8266e4e155` |
| xdp-http | `f361637fc37edfef50e9e738ea7a559082d9769e255ec2a5b92e1ccfce1efeee` |
| hfast | `c35e29bd34bec8b1c779312ed0e05dd397dd6c5da0eb317ddc415a0914e38ba2` |

Raw logs and metadata remain in the local `benchmark-results/20261122-144829/` directory and are excluded from version control.
