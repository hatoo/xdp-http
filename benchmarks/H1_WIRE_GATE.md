# Independent H1 wire gate

`scripts/h1_wire_server.py` is a Python stdlib TCP peer with exact wire bytes.
It covers ordinary/fragmented/informational responses, headers just below, at,
and above 32 KiB, 131071-byte bodies, chunk extensions/trailers, close-delimited
bodies, malformed/duplicate/ambiguous lengths, upgrades, extra responses in the
same segment, incomplete headers/bodies/chunks, real resets and partial timeouts.

Run `python3 -m unittest discover -s scripts -p 'test_h1_wire.py' -v` for the
oracle fault tests and real loopback fixture checks. Those do not exercise AF_XDP.

After building the intended candidate, run the native matrix on a Linux host
with permission to create network namespaces and attach AF_XDP:

```sh
sudo python3 scripts/smoke_h1_wire.py --binary /absolute/frozen/xdp-http \
  --output /absolute/new-results-directory
```

Every case uses a fresh namespace, four connections, one/two workers and queues,
veth generic/SKB XDP, copy mode and disabled offloads. Server/client CPU pools
are fixed and disjoint. Topology and actual command lines are saved. On a
two-vCPU runner both client workers share one CPU; this is multiple-worker
correctness coverage, not a scaling measurement. No physical NIC or hardware
zero-copy claim is made.

Each response is held for 1.1 seconds after receiving the complete request,
beyond the client's one-second sending window. The three-second request timeout
and final drain then produce exactly four requests, independent of throughput.
Success means four fully framed responses and no errors; negative cases mean
four errors, zero successes, and exactly the expected timeout class. Every
worker must participate. Wire bytes must match the report exactly. The peer
records each write and the actual Linux TCP_INFO acknowledged-byte counter.
Every intermediate fragment and pre-reset prefix must be acknowledged. A
final fragment may be consumed just before the client exits or rejects the
response, causing RST before its ACK. Its actual ACK count is retained and the
client must still report all consumed bytes exactly. A separate socket reference
keeps the counter readable even after asyncio closes its transport.
Missing/duplicate connections, incomplete byte ledgers, fixture errors,
dispatch drops, wrong exit statuses and startup failures fail the gate.

The normal binary does not expose histogram lengths. `--require-samples`
requires explicit per-worker and merged counts; it never infers samples from
completions. CI freezes and tests the unmodified runtime first, then a separate
build with only the pinned PR4 reporting patch (`971d1eff`) applied. Protocol,
transport and sample-recording sources stay identical. Both builds run all
40 new H1 cases; the reporting build also runs the existing 56 H1/H2/H3 and
small-window cases using qualified fixtures at `10886150`. CI records source
hashes, the exact overlay patch, raw reports, wire ledgers and binary hashes.

These are correctness tests, not throughput or latency benchmarks. The
intentional response delay must never be used to claim a performance change.
