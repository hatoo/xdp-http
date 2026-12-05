# Bounded GOAWAY peer

`cargo build --locked --release --example h3-goaway-peer` builds an independent
Quinn peer for the C501 ordered-cancellation experiment. Its fixed request is
`GET https://localhost/`, with a 13-byte
response, no added headers, and one complete 512- or 4096-stream window per
connection. `half` rejects exactly the upper half; `empty` sends GOAWAY above
every request and rejects none. The latter is an empty-suffix control, not a
no-GOAWAY workload.

The peer uses literal QPACK and HTTP/3 frames and never imports the client
protocol implementation. It advertises exactly one request window and prevents
credit replenishment before responding. It sends GOAWAY followed by the accepted
responses without a deliberate hold. Critical streams and rejected send halves
stay open until connection retirement. This avoids injecting an extra FIN or
RESET when the batch is queued. Idle retirement bounds connections whose client
does not send a final close or ACK. The live-task limit is explicit: reaching it
refuses admission and invalidates the trial. It does not silently drop work.

Qualification exposed a client lifecycle defect: normal GOAWAY retirement
dropped the UDP socket without sending a QUIC close. Both initial native runs
exhausted the 256-connection peer bound and then failed with connect errors.
The client now queues H3_NO_ERROR after every accepted response drains and uses
the existing best-effort close flush before dropping that socket. No request,
latency, dispatch or cancellation accounting changes. The bound and three-second
idle timeout remain unchanged. The runner requires an independently observed
H3_NO_ERROR for each completed connection; idle expiration does not count as a
successful retirement. A lost close can still require normal QUIC idle cleanup.

The peer's JSONL is a **queued-work ledger**, not proof of response delivery.
`scripts/smoke_quinn_goaway.py` reconciles every admitted/batched/retired connection
with the actual client's starts, completions, latency samples, intentional
cancellations, response/control bytes, and zero unexpected errors or dispatch drops. A partial
batch, refusal, missing ledger entry, or timeout fails
qualification; failures remain in the output. The runner records CPU time,
placement including SMT, queue count, offloads, and both binary SHA256 values.
It gives each trial a fresh network namespace and runs 1/2-worker cases.

A duration can end during a replacement handshake before any request starts.
These terminal connections have separate zero-request ledger entries, bounded
by the worker count. They record transport APPLICATION_ERROR before 1-RTT,
H3_NO_ERROR after it, or a still-unfinished handshake/connection when the harness
stops the peer after the client exits. The latter is reported as
`unstarted_shutdown`, never as an observed normal close. No idle expiry or
other transport error is accepted. These entries earn no samples and cannot absorb a partial
batch or client connect error. Every started request must still reconcile with
a full batch. Completed batches have exact response/control byte totals; any
SETTINGS bytes consumed on a connected zero-request terminal are reported
separately and bounded by that peer's recorded three-byte prelude.

The separate aioquic oracle reads every accepted body and FIN, independently
decodes QPACK with pylsqpack, verifies the exact GOAWAY cutoff, and rejects any
response on a cancelled stream. Its full wire buffers are not enabled during
native trials. The custom client's opt-in UDP test exercises three reconnects
at 8/512/4096 streams for each mode against a two-connection peer bound, requiring
all three normal closes. Eighteen additional zero-request UDP probes cover both
terminal-close phases and deliberately unfinished handshakes at shutdown.
The existing small sparse, repeated/lowered,
partial, 32 KiB, reset, and timeout GOAWAY suites remain enabled separately.

```sh
python scripts/quinn_goaway_oracle.py --peer /absolute/frozen/h3-goaway-peer \
  --streams 4096 --mode half --output /new/oracle-results
XDP_HTTP_GOAWAY_PEER=/absolute/frozen/h3-goaway-peer \
XDP_HTTP_GOAWAY_RESULTS=/new/udp-results \
  cargo test --locked --release quinn_goaway_timing_accounting -- --ignored --nocapture
sudo python scripts/smoke_quinn_goaway.py --binary /absolute/frozen/xdp-http \
  --peer /absolute/frozen/h3-goaway-peer --output /new/native-results
```

The installed WSL development runner has no custom-peer selector; do not change
its configuration or overwrite the main binary to run this fixture. Hosted CI
qualifies correctness, including an explicit C501 algorithm overlay on the same
repaired current source. CI records the overlay patch and uses a separate Cargo
target. Hosted SMT placement is not qualified performance evidence.

No C501 speedup is established by these tests. Acceptance still requires a
client-limited affected benchmark with immutable equally repaired own-baseline
and candidate binaries, fixed peer and disjoint physical CPU pools, warmups,
alternating trials, independently reversed confirmation, and an ordinary
no-GOAWAY guard. Preserve every final drain and cancellation count. WSL/veth
SKB/copy results must not be presented as physical-NIC/zero-copy results.
