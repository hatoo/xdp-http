# Validation record

Checks performed in the development environment on 2026-11-22:

- `cargo test --locked`: nine tests passed, covering fragmented HTTP responses, every split boundary, Content-Length, chunked encoding and trailers, FIN framing, truncation, ambiguous framing, header limits, large bodies, and source-port uniqueness and reuse delays.
- `cargo clippy --all-targets --locked -- -D warnings`: passed.
- `cargo build --release --locked`: passed.
- `target/release/xdp-http --help`: passed.
- `bash -n scripts/smoke.sh`: passed.

An integration test was attempted with
`unshare --user --map-root-user --net bash scripts/smoke.sh`.
veth creation, offload configuration, HTTP fixture startup, interface queries,
and UMEM initialization succeeded. However, libbpf failed to load BPF programs
with `Operation not permitted`, preventing AF_XDP socket creation.
The host had `kernel.unprivileged_bpf_disabled=2`, and `sudo -n true` failed
because a password was required.

## User-run integration tests with root privileges

Logs shared from `sudo unshare --net bash scripts/smoke.sh` initially confirmed
these results in generic/SKB + copy mode:

| Response framing | Completed | Request errors | Connection errors |
| --- | ---: | ---: | ---: |
| Content-Length | 6419 | 0 | 0 |
| chunked / trailer | 6281 | 0 | 0 |
| Connection close | 2074 | 0 | 0 |

Because bpffs was unavailable, libxdp fell back to a single program without a
dispatcher. These three cases passed. Startup of the fourth case failed with
`Device or resource busy (os error 16)`, and the original script then failed
with `KeyError` while reading the missing statistics.
The logs do not identify the exact source of EBUSY. The dependency code includes
socket deletion and XDP detach handling when a socket is dropped.

To avoid interference from resource reuse, the script was changed to create a
fresh network namespace, veth pair, and server for each case. It now distinguishes
startup failures from expected request errors and checks error types and
statistics consistency. All three Python tests for the validation logic and the
shell syntax check passed.

### All cases passed with the revised script

The user ran the revised script as root. The shared log ended with
`AF_XDP smoke tests passed`.

| Case | Started | Completed | Request errors | Timeouts |
| --- | ---: | ---: | ---: | ---: |
| `/` | 6330 | 6330 | 0 | 0 |
| `/chunked` | 6125 | 6125 | 0 | 0 |
| `/close` | 1808 | 1808 | 0 | 0 |
| `/truncated` | 2165 | 0 | 2165 | 0 |
| `/reset` | 2449 | 0 | 2449 | 0 |
| `/stall` | 2 | 0 | 2 | 2 |

Connection errors were zero in every case. The nonzero exit statuses and
`no HTTP responses completed` messages in the last three cases were expected.
The tests verified response completion, truncated-response and RST detection,
timeouts, and consistent accounting over real AF_XDP traffic.
The bpffs warnings remained, but all cases passed using the single-program fallback.

**The veth integration tests passed in generic/SKB + copy mode. Repeated restarts
on the same queue, native XDP, and zero-copy remain unverified. These tests use a
Python fixture to check functionality; they are not performance benchmarks.**

To run the success and failure cases with host root privileges, execute this
command from the repository root:

```sh
sudo unshare --net bash scripts/smoke.sh
```

The tests use dedicated network namespaces and do not modify existing host NICs.
