# Source provenance

QPACK and the initial HTTP/3 framing readers were adapted from
[hatoo/shb](https://github.com/hatoo/shb), commit
`e62fec25144ebb96ca3e25982025cb55f74160d1` (MIT; see LICENSE-shb).

xdp-http adds bounded response headers, Content-Length and FIN validation,
control SETTINGS validation, duplicate critical-stream checks, and a scheduler
that drives the local QUIC transport through smoltcp UDP. Refused and
GOAWAY-rejected requests are counted as errors rather than replayed.

The pending request-write gate follows `http3::flush_unsent` in hatoo/shb,
commit `b04b25c54cd62c91090a4222e1e760e87d897eab` (MIT; see LICENSE-shb).
