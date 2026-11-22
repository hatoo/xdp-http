# Source provenance

QPACK and the initial HTTP/3 framing readers were adapted from
[hatoo/shb](https://github.com/hatoo/shb), commit
`e62fec25144ebb96ca3e25982025cb55f74160d1` (MIT; see LICENSE-shb).

xdp-http adds bounded response headers, Content-Length and FIN validation,
control SETTINGS validation, duplicate critical-stream checks, and a scheduler
that drives the local QUIC transport through smoltcp UDP. Refused and
GOAWAY-rejected requests are counted as errors rather than replayed.

The bounded request-slot design follows this repository's HTTP/2 candidate
`e5ffd11` (PR #2), adapted to u64 stride-four IDs, ordered mutable scans and
HTTP/3's inclusive GOAWAY boundary. It does not depend on the HTTP/2 patch.
