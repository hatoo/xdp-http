# Native long-Huffman qualification

This experiment tests the compact shared HPACK/QPACK validator against xdp-http
main `8204fd253e288c910f60180392df519d464f37dc`. It is experimental until its own
AF_XDP measurements pass; shb's separate improvement is motivation only.

The independent Quinn example is adapted from
[shb a31db9e](https://github.com/hatoo/shb/blob/a31db9e/examples/h3-header-peer.rs)
under MIT. Python-hpack constructs ignored Huffman fields, pylsqpack decodes
them independently, and an aioquic client checks every response byte, the
13-byte body, FIN, and the persistent control stream. Fixtures cover static
headers, 15-byte and 4/16 KiB Huffman values, and a raw 16 KiB control.

`scripts/smoke_h3_headers.py` requires an explicit client and peer. Each case
uses a fresh network namespace, veth generic/SKB and copy mode, disabled
offloads, one queue per worker, fixed disjoint CPU sets, eight connections and
32 streams per connection. The unchanged client issues for a fixed duration
and drains its final requests. The audit requires exact peer requests/finished
responses, client completions/latency samples and response/control byte totals,
normal connection close, and zero errors, timeouts, or dispatch drops. It
retains all per-worker counts, forwarding, CPU topology, commands, binary
hashes, raw reports, latency summaries and peer loss counters.

The installed development runner cannot select this custom peer. The
branch-owned `h3-headers.yml` workflow runs the actual baseline and candidate
with privilege; it leaves the shared local runner unchanged. Existing H1/H2/H3
and malformed HPACK/QPACK workflow checks remain required for correctness.

`benchmarks/h3_headers_compare.py` screens the affected 4/16 KiB workloads
before timing: at least 90% client CPU, at most 75% on the busiest peer thread,
disjoint physical client/peer cores, and zero peer-reported loss. A failed gate
preserves the evidence and defers performance validation without retrying.
If qualified, it runs separate warmups, three alternating four-second trials
per binary/case, then independently reverses workload and variant order.

The report requires manual review. Its conservative eligibility check requires
both affected cases to exceed 3% in each phase, including slowest-candidate vs
fastest-baseline separation, continuing saturation, and control medians within
5%. This does not establish tail-latency equivalence, a general H2/H3 gain,
physical-NIC performance, or hardware zero-copy performance. Client CPU also
excludes some softirq work.

Example, with independently built immutable binaries and a fresh output path:

```sh
sudo .venv/bin/python scripts/smoke_h3_headers.py \
  --binary /absolute/candidate/xdp-http --peer /absolute/h3-header-peer \
  --output /absolute/new-correctness-results
sudo .venv/bin/python benchmarks/h3_headers_compare.py \
  --baseline /absolute/baseline/xdp-http --candidate /absolute/candidate/xdp-http \
  --peer /absolute/h3-header-peer --output /absolute/new-timing-results
```
