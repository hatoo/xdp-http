# Latency sample accounting

The final report includes `worker_<id>_latency_samples` for every worker and
`latency_samples` for the merged histogram. Both come from `Histogram::len()`.
Each must equal the corresponding `completed` count; worker counts sum to the
merged count. Empty workers and runs without completed responses report zero.
Failed or timed-out requests do not contribute successful-response samples.
Completed non-2xx responses do contribute samples.

All worker histograms are checked before writing the report, so an extra sample
in one worker cannot conceal a missing sample in another. A mismatch returns an
error without a partial statistics report. An ordinary run with no completed
responses still prints its error counts and explicit zero sample counts before
returning its existing failure status. Timestamp collection, histogram precision,
sample recording and percentile calculations are unchanged. Validation happens
after workers finish and does not add work to the request path.

Audit a saved stdout report with:

```sh
python3 scripts/check_latency_samples.py < output.txt
python3 -m unittest discover -s scripts -p 'test_latency_samples.py' -v
cargo test --locked report_tests
```

The checker requires explicit counts and rejects absent, non-integer, duplicate,
extra, short or inconsistent fields. It also checks final request drain, status
totals and worker sums. It never substitutes completion counts for missing
sample counts. This is an accounting check, not proof of response-body contents
or latency accuracy.

The dedicated `latency-accounting.yml` workflow builds the checked-out candidate,
records its revision and SHA-256, and wraps that actual executable with the
checker. Independent fixtures are pinned at
`10886150dd116a2be778d5b9e6b235821ac3e404`; their production client source is not
built. The existing smoke scripts and their exit/error assertions are unchanged.
An audit failure returns status 2, so it cannot pass as an expected negative
case (status 1). Each `LATENCY_AUDIT` log row includes the actual process status,
protocol, path, executable hash, worker counts and merged counts.

The 56 native cases use fresh network namespaces, one/two workers and veth
generic/SKB + copy mode: 12 H1, 16 H2, 14 H3 and 14 H3 with small initial flow
control windows. They cover normal and fragmented/large responses, trailers,
truncation, resets and timeouts. The smoke oracle checks final drain, expected
errors and zero dispatch drops. Histogram counts are checked for both successful
and expected-negative cases. This workflow makes no throughput, physical-NIC or
hardware-zero-copy claim.
