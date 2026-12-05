# Final HTTP/3 close regression

A duration run must finish all responses and submit its normal connection closes
before disposing of the local UDP sockets and AF_XDP frames. One smoltcp poll
emits at most one datagram per UDP socket. A final ACK ahead of the close can
therefore leave the close queued when a worker exits.

The post-drain observer on main `8204fd2` (observer commit `54ba67b`) constructed
and successfully enqueued all 80 closes in ten one/two-worker header cases.
Eighteen 48-byte closes remained in UDP queues after the old single poll. Each
case's stranded-close count equaled the independent Quinn peer's missing-close
count. All response and latency ledgers passed; the strict terminal checks failed.
See [the observer workflow](https://github.com/hatoo/xdp-http/actions/runs/47475837461)
and its `h3-headers-54ba67b4fc986bbc2db55ffa2ca407f73b693b78` artifact.

The repair drains existing UDP queues before enqueueing closes, then drains the
closes and collects local TX completions. Both phases share a one-second deadline;
enqueue, service, or deadline errors propagate. A newly requested close supersedes
an unsent application datagram. No peer acknowledgement is required, and dispatch
receivers remain alive through the final-service barrier. Request counts and
latency samples are unaffected. This is a correctness repair, with no speed claim.

`cargo test --locked final_close` covers queued predecessors, full UDP rings,
device backpressure, delayed completion, bounded failure, and stale datagrams.
The independent header workflow uses a bounded Quinn peer and separately decoded
wire fixtures. It requires exact request/response/FIN/byte/sample counts, zero
unexpected errors or dispatch drops, and H3_NO_ERROR for every connection in all
five header workloads at one and two workers. Silence and idle cleanup fail.

To run that matrix against an explicit candidate on a host with AF_XDP privileges:

```sh
cargo build --locked --release --bin xdp-http --example h3-header-peer
sudo .venv/bin/python scripts/smoke_h3_headers.py \
  --binary "$PWD/target/release/xdp-http" \
  --peer "$PWD/target/release/examples/h3-header-peer" \
  --output /absolute/path/to/new-results
```

Use `scripts/qpack-requirements.txt` for the independent Python dependencies.
Each case creates a fresh namespace; veth uses generic/SKB XDP and copy mode,
with offloads disabled and fixed disjoint client/peer CPU pools. These correctness
runs do not qualify throughput gains or physical-NIC behavior.
