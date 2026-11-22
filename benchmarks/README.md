# Comparing shb and xdp-http

Run from the repository root:

```sh
sudo python3 benchmarks/compare.py
```

The default run takes about three minutes. It saves a median-throughput table in
`benchmark-results/<timestamp>/SUMMARY.md`, individual measurements in
`results.json`, and raw logs, commands, and nginx configuration in each trial
directory. A connection or request error aborts the benchmark; that measurement
is not accepted.

Conditions:

- HTTP/1.1 GET with keep-alive, a fixed 5-byte response, and two nginx workers.
- Connection counts of 1, 16, 64, and 256. Each tool runs for five seconds, three times per connection count. Execution order alternates, and the report uses median RPS.
- Each tool first runs a discarded one-second trial at each connection count. This uses a separate process and namespace, so it does not warm up the measured connections themselves.
- Clients are pinned to CPU 2, with shb using `-t 1`. nginx is pinned to CPUs 4 and 6. These are separate physical cores in the test environment.
- Both tools communicate over veth between separate client and server network namespaces.
- AF_XDP uses generic/SKB + copy mode. veth checksum, segmentation, and GRO offloads are disabled for both tools.
- Every trial creates fresh namespaces and a veth pair, then removes them on exit. Existing host NIC settings are left unchanged.
- shb uses a release build of the current working tree, including uncommitted changes. Binary SHA256 hashes, the git HEAD, and a change summary are recorded.
- xdp-http uses `/usr/local/bin/xdp-http`. Update the installed binary before benchmarking a new build.

Override CPU assignments and binaries with `--client-cpu`, `--server-cpus`,
`--shb`, `--xdp`, and `--nginx`. Adjust measurement duration and repetitions with
options such as `--duration 10 --repeats 5`.

This is a WSL/veth comparison. It does not establish native XDP or zero-copy
performance on physical NICs. Server capacity can also limit throughput.
CPU seconds cover the client process and its threads, excluding server work and
some softirq processing. Latencies are reported by each tool and may use
different measurement definitions.

File capabilities on the generator alone do not grant the benchmark script
permission to create namespaces and veth devices. The complete benchmark,
including environment setup, therefore requires sudo.
