# HTTP/2 response metadata and benchmark accounting

`Client::complete_headers` previously accepted `Content-Length` in 1xx
informational headers, 204 responses (including length zero), and trailers.
The subsequent END_STREAM could record a successful request and latency sample.
These placements are forbidden by RFC 9110 sections
[8.6](https://www.rfc-editor.org/rfc/rfc9110.html#section-8.6) and
[6.5.1](https://www.rfc-editor.org/rfc/rfc9110.html#section-6.5.1).

The client now rejects the affected stream, counts one request error, and queues
RST_STREAM(PROTOCOL_ERROR) within the existing output bound. Other streams can
complete. The whole HPACK block is decoded before this decision, so compression
errors still fail the connection, including on previously closed streams.
Valid 304 representation lengths, body validation, flow control, and latency
sampling remain in place. This is an accounting repair, with no speedup claim.

Five Rust regression tests cover plain and Huffman length fields, padded and
priority HEADERS, every header/transport split, CONTINUATION, mixed valid and
invalid streams, late frames, resets, expiration, compression errors, bounded
output, and exact sample totals. On base `d475df1`, three rejection tests fail
while both valid-response and compression-error controls pass. All five pass
with the repair. The full debug and release suites each pass 352 tests; six
opt-in tests are ignored in those default invocations.

The independent hyper-h2 fixture adds four malformed cases, a mixed-stream case,
and valid 204/304 controls. Python-hpack and hyperframe decode the emitted fields,
DATA, padding, END_STREAM, and CONTINUATION independently. The opt-in Rust peer
test exercises all 15 fixture paths and validates completions, errors, timeouts,
and one sample per successful request. `smoke.sh` exercises the same cases with
the actual AF_XDP executable at one and two workers in fresh namespaces; the
configured Rust CI runs this against its own source-bound release build.

Relevant local checks:

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
cargo test --locked --release
cargo +1.91.0 check --locked --all-targets
python -m unittest discover -s tests -p test_h2_server.py -v
XDP_HTTP_H2_PYTHON=/path/to/fixture/python cargo test --locked --release hyper_h2_interoperability -- --ignored
sudo env XDP_HTTP_BIN=/absolute/path/to/candidate XDP_HTTP_H2=1 XDP_HTTP_H2_PYTHON=/path/to/fixture/python unshare --net bash scripts/smoke.sh
```

Use a separate Cargo target directory per source worktree. Reusing a target
directory across the test-only baseline and candidate can reuse a stale test
executable when their package identity and source timestamps overlap. Local
validation of this repair uses a fresh candidate target directory. The installed
development runner's smoke command is bound to its configured checkout; it does
not by itself test an isolated candidate. Ordinary native comparisons use its
explicit binary-path options with immutable binaries and fixed counterparts.
