# Comparing shb and xdp-http

Recorded results: [hfast, one and two workers](HFAST_RESULTS.md) and
[nginx, one worker](RESULTS.md).

Run from the repository root after building the clients and server:

```sh
cargo build --release --locked
cargo build --release --locked --manifest-path ../shb/Cargo.toml
cargo build --release --locked --manifest-path ../hfast/Cargo.toml
sudo python3 benchmarks/compare.py --server hfast
```

For the original nginx comparison:

```sh
sudo python3 benchmarks/compare.py --server nginx
```

The default hfast run takes about four to five minutes; nginx takes about three.
Results are saved to `benchmark-results/<timestamp>/SUMMARY.md` (median RPS),
`results.json` (individual measurements), and per-trial directories containing
raw output, commands, and server configuration/affinity. Results are saved as
trials finish. A client error, forwarding drop, missing worker progress, or
unexpected hfast affinity aborts the benchmark rather than accepting that trial.

## hfast configuration

- HTTP/1.1 GET with keep-alive and hfast's fixed 13-byte `Hello, World!` response.
- HTTP/3 is disabled with `--quic 0`. Four TCP workers run on CPUs 0, 2, 4, and 6.
- hfast pins its own workers to CPU IDs 0 through N−1 during startup. The benchmark waits for that initialization, moves each worker to its configured server CPU, and verifies the affinity before and after each measurement. An outer `taskset` alone would be overridden by hfast.
- hfast's existing CPU-modulo reuseport steering remains enabled. It can produce uneven server-worker utilization. Server process CPU time, including all its threads, is recorded alongside client CPU time.
- Clients run with 1 and 2 workers, using CPUs 8 and 10 in order. These are separate physical cores from the server on the development machine. Adjust CPU lists for other machines.
- Both clients receive the same allowed CPU mask. xdp-http additionally pins each worker individually; shb relies on OS scheduling within that mask.

## Common measurement conditions

- Connection counts of 1, 16, 64, and 256. Configurations with fewer connections than workers are skipped. Counts are totals across workers.
- Each tool runs for five seconds, three times per configuration. Execution order alternates, and the report uses median RPS.
- Each tool first runs a discarded one-second trial per configuration. This uses a separate process and namespace, so it does not warm up the measured connections themselves.
- Both tools communicate over veth between separate client and server network namespaces. Both use the same veth queue count, matching the client worker count.
- AF_XDP uses generic/SKB + copy mode. veth checksum, segmentation, and GRO offloads are disabled for both tools.
- Every trial creates fresh namespaces and a veth pair, then removes them on exit. Existing host NIC settings are left unchanged.
- The release binaries come from the current working trees, including any uncommitted changes. Binary hashes, git HEADs/diffs, CPU topology, commands, and affinity records are saved.
- xdp-http now defaults to `target/release/xdp-http`, so measurements use the newly built parallel implementation rather than an older installed binary. No reinstall or file-capability update is needed for this root-run benchmark.

The nginx configuration serves a 5-byte response with two workers on CPUs 4 and
6. It defaults to one client worker on CPU 2, retaining the original comparison's
CPU assignments.

## Options

```sh
# Longer runs on hfast, at a fixed total of 256 connections
sudo python3 benchmarks/compare.py --server hfast \
  --thread-counts 1,2 --connection-counts 256 --duration 10 --repeats 5
```

Override CPU assignments and binaries with `--client-cpus`, `--server-cpus`,
`--shb`, `--xdp`, `--hfast`, and `--nginx`. Provide at least one client CPU per
worker. CPU lists must be disjoint and within the invoking process's allowed
mask. hfast must also be able to perform its initial CPU 0 through N−1 pinning;
the benchmark fails if that initialization cannot be verified.

This is a WSL/veth comparison. It does not establish native XDP or zero-copy
performance on physical NICs. Server capacity and reuseport distribution can
also limit throughput. Process CPU times exclude some softirq work. Latencies
are reported by each tool and may use different measurement definitions.

File capabilities on the generator alone do not grant the benchmark script
permission to create namespaces and veth devices. The complete benchmark,
including environment setup, therefore requires sudo.
