#!/usr/bin/env bash
# Run via: sudo unshare --net bash scripts/smoke.sh
# The network namespace is destroyed on exit; no host interfaces are changed.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $(readlink /proc/self/ns/net) == $(readlink /proc/1/ns/net) ]]; then
    echo 'Run in a fresh network namespace: sudo unshare --net bash scripts/smoke.sh' >&2
    exit 1
fi
# Each case owns its network namespace, XDP attachment, and TCP tuples. Closing
# an AF_XDP socket can leave deferred kernel teardown behind on a reused queue.
if [[ $# == 0 ]]; then
    paths=(/ /chunked /close /truncated /reset /stall)
    if [[ ${XDP_HTTP_H2:-0} == 1 ]]; then
        paths=(/ /interim /continuation /trailers /large /truncated /reset /stall)
        "${XDP_HTTP_H2_PYTHON:-python3}" -c 'import h2' || {
            echo 'Install scripts/h2-requirements.txt and set XDP_HTTP_H2_PYTHON' >&2
            exit 1
        }
    fi
    for threads in 1 2; do
        for path in "${paths[@]}"; do
            XDP_HTTP_THREADS="$threads" unshare --net bash scripts/smoke.sh --case "$path"
        done
    done
    echo 'AF_XDP smoke tests passed'
    exit 0
fi
if [[ $# != 2 || $1 != --case ]]; then
    echo 'Usage: smoke.sh [--case PATH]' >&2
    exit 2
fi
path=$2
case "$path" in
    /|/chunked|/close|/interim|/continuation|/trailers|/large) connections=4 ;;
    /truncated|/reset|/stall) connections=2 ;;
    *) echo "Unknown test case: $path" >&2; exit 2 ;;
esac
threads=${XDP_HTTP_THREADS:-1}
echo "Testing $path with $threads workers in a fresh network namespace" >&2
bin=${XDP_HTTP_BIN:-target/release/xdp-http}
test -x "$bin"
ip link add xdp-client numrxqueues "$threads" numtxqueues "$threads" \
    type veth peer name xdp-server numrxqueues "$threads" numtxqueues "$threads"
ip link set lo up
ip link set xdp-client up
ip link set xdp-server up
ip addr add 198.18.0.2/24 dev xdp-server
# AF_XDP sees packets before the receiving kernel completes veth offloads.
ethtool -K xdp-server tx off tso off gso off gro off
# The client address 198.18.0.1 belongs to smoltcp, not Linux.
ulimit -l unlimited 2>/dev/null || true
protocol_args=()
if [[ ${XDP_HTTP_H2:-0} == 1 ]]; then
    protocol_args=(--http2 --parallel 4)
    "${XDP_HTTP_H2_PYTHON:-python3}" scripts/h2_server.py &
else
    python3 scripts/server.py &
fi
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; ip link del xdp-client 2>/dev/null || true' EXIT
python3 - <<'PY'
import socket, time
for _ in range(100):
    try:
        with socket.create_connection(('198.18.0.2', 8080), timeout=.1):
            break
    except OSError:
        time.sleep(.02)
else:
    raise SystemExit('fixture did not start')
PY
status=0
result=$("$bin" --interface xdp-client --source 198.18.0.1/24 \
    --target 198.18.0.2 --port 8080 --connections "$connections" \
    "${protocol_args[@]}" --threads "$threads" --duration 1 --timeout 1 --path "$path") || status=$?
echo "$result"
python3 scripts/check_smoke.py "$path" "$status" "$threads" <<< "$result"
