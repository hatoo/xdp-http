# HTTP/3 GOAWAY accounting gate

`scripts/smoke_goaway.py` tests an explicitly selected client binary against a
pinned independent aioquic peer. It captures actual emitted QUIC STREAM bytes,
offsets and FINs, decodes the control stream, and reconciles all submitted
requests with completed samples or expected errors. Identical retransmissions
and reordered fragments are accepted; conflicting overlaps and gaps fail.

The peer admits eight requests per connection and holds responses until after
the client's one-second submission interval. Sparse cases finish stream 4 first
and require its replacement request before sending GOAWAY. This proves that a
prior completion was processed and leaves a hole below the final cutoff. Every
accepted response must fully drain. The fixed delay and small request budget
make this a correctness gate, **not a throughput benchmark**.

Expected counts per connection:

| Case | Started | Samples | GOAWAY cancellations | Other expected errors |
| --- | ---: | ---: | ---: | --- |
| all | 8 | 0 | 8 | 0 |
| half | 8 | 4 | 4 | 0 |
| empty | 8 | 8 | 0 | 0 |
| sparse | 9 | 3 | 6 | 0 |
| lowering | 9 | 3 | 6 | 0 |
| partial | 9 | 3 | 6 | 0 |
| large | 9 | 3 | 6 | 0 |
| reset | 9 | 2 | 6 | 1 reset below the cutoff |
| timeout | 9 | 2 | 6 | 1 timeout below the cutoff |

`lowering` sends cutoffs 24, 24, 12. `partial` leaves an incomplete response on
rejected stream 12. `large` combines lowering and a partial rejected response
with two fragmented 32 KiB accepted bodies. Ordinary bodies contain 13 bytes.
Small accepted responses are queued together before flushing, so the half
case's four complete responses can share a datagram. Large bodies retain their
4096-byte fragment flushes. This avoids generating one tiny UDP datagram per
response while workers finish the final drain; the zero-drop check still fails
on any observed dispatch drop.
All cases require zero connect errors and dispatch drops, exact worker and
merged histogram counts, and complete task/process cleanup. Negative outcomes
are intentional; they must match the independent request and wire ledger.

Run the unprivileged wire decoder and audit corruption tests:

```sh
python -m venv .venv
.venv/bin/python -m pip install -r scripts/qpack-requirements.txt
.venv/bin/python -m unittest discover -s tests -p test_h3_goaway.py -v
XDP_HTTP_H3_PYTHON="$PWD/.venv/bin/python" cargo test --locked --release \
  aioquic_goaway_accounting -- --ignored --nocapture
```

Run all 18 native cases, one connection per worker, in fresh namespaces:

```sh
sudo .venv/bin/python scripts/smoke_goaway.py \
  --binary /absolute/path/to/immutable/xdp-http \
  --output /absolute/path/to/new/goaway-results
```

The driver records the selected executable's SHA-256, command, CPU topology,
per-worker counts, peer packets, and cleanup state in every `result.json`.
Client and peer CPU pools are disjoint. With only two available CPUs, two
client workers share one CPU; this is explicitly recorded. Network logs record
veth queue counts and offload settings. These cases use generic/SKB XDP and
copy mode, with no physical-NIC or hardware-zero-copy claim.

The installed development runner cannot select this peer. Do not change its
configuration or substitute a smoke run against a different binary. The
`H3 GOAWAY accounting and AF_XDP` workflow runs the current revision and the
immutable C501 baseline `99e2161` and experimental runtime `f03c3cb`, each with
a separate build target and 18 native cases. Passing this gate does not accept
the experimental optimization. It still needs an affected own-baseline native
performance comparison, alternating trials, independent confirmation, fixed
peer/CPU/workload settings, and complete accounting without this fixture's
artificial wait in the measured phase.
