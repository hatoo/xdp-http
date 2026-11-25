# HTTP/3 critical-stream closure regression

The QUIC receiver previously emitted `Finished` only for client bidirectional
streams. FIN or RESET_STREAM on a peer control/QPACK stream was invisible to the
HTTP/3 closure check. An independent aioquic peer reproduces all six combinations:
four active requests timed out instead of detecting the connection error.

The receiver now reports peer uni termination once, after any readable data and,
for FIN, only after gaps are filled. It retains final-size and flow-control
validation for duplicates and late data. HTTP/3 remembers an early reset until
the stream type is known. A recognized critical closure rejects the current
batch before request completions and queues application close `0x104`. The worker
attempts to flush that close before dropping the UDP socket. Previously completed
responses keep their latency samples; remaining requests are failed once.

Unknown types and streams closed before a complete type remain tolerated, as
required by [RFC 9114 section 6.2](https://www.rfc-editor.org/rfc/rfc9114.html#section-6.2).
Critical closure uses the connection error specified in
[section 6.2.1](https://www.rfc-editor.org/rfc/rfc9114.html#section-6.2.1) and
[RFC 9204 section 4.2](https://www.rfc-editor.org/rfc/rfc9204.html#section-4.2).

This is a correctness repair, with no throughput claim. On the tested x86-64
build, each retained peer receive entry grows from 96 to 104 bytes (at most 128
additional bytes for HTTP/3's 16-stream limit). The terminal flag adds no per-event
allocation and prevents duplicate terminal notifications. Request stream layout,
latency timestamp/recording code, limits and ordinary protocol fixtures are unchanged.

Run the normal debug/release suites, formatting and strict Clippy. With the pinned
aioquic requirements installed, also run:

```sh
XDP_HTTP_H3_PYTHON=/path/to/venv/bin/python cargo test --release aioquic_critical_stream_closure -- --ignored --nocapture
XDP_HTTP_H3_PYTHON=/path/to/venv/bin/python cargo test --release aioquic_critical_fix_under_disruption -- --ignored --nocapture
```

The closure test checks 12 independent wire cases, exact request/sample counts,
and peer-decrypted `0x104` closes. Unit cases cover fragmented types, FIN before
gaps, reset before type, duplicate/late frames, final sizes, flow control, stream
limits, same-batch responses and earlier valid completions. The disrupted normal
H3 case completes 12 large responses despite packet loss, reordering and duplicates.

The dedicated CI workflow builds the actual candidate, saves source/binary hashes
and raw process exits, and runs the existing 56 AF_XDP cases against pinned ordinary
fixtures. It also runs 24 new closure cases in fresh namespaces (one/two workers,
three critical types and three harmless type conditions, each with FIN/RESET):

```sh
sudo /path/to/venv/bin/python scripts/smoke_critical.py \
  --binary /absolute/path/to/candidate --output /absolute/path/to/new-results
```

Expected negative cases must report request errors with zero successes, timeouts,
connection errors or dispatch drops, plus peer-observed `0x104` closes. Unknown
stream cases must succeed and fully drain. These are veth generic/SKB + copy
correctness checks, not physical-NIC or hardware-zero-copy performance evidence.
