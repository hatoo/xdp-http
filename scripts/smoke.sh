#!/usr/bin/env bash
# Run via: sudo unshare --net bash scripts/smoke.sh
# The network namespace is destroyed on exit; no host interfaces are changed.
set -euo pipefail
cd "$(dirname "$0")/.."
if [[ $(readlink /proc/self/ns/net) == $(readlink /proc/1/ns/net) ]]; then
    echo 'Run in a fresh network namespace: sudo unshare --net bash scripts/smoke.sh' >&2
    exit 1
fi
# Resolve once before dispatch so every nested protocol/case uses this binary.
bin=${XDP_HTTP_BIN:-target/release/xdp-http}
if [[ ! -f $bin || ! -x $bin ]]; then
    echo "Smoke binary is not an executable file: $bin" >&2
    exit 1
fi
# NUL-delimited output preserves even a filename ending in a newline.
IFS= read -r -d '' XDP_HTTP_BIN < <(readlink -ez -- "$bin")
export XDP_HTTP_BIN
bin=$XDP_HTTP_BIN
# The default development suite now covers all implemented protocols. Explicit
# H2/H3 modes remain useful for running a single protocol.
if [[ $# == 0 && ${XDP_HTTP_H1_ONLY:-0} != 1 && ${XDP_HTTP_H2:-0} != 1 && ${XDP_HTTP_H3:-0} != 1 ]]; then
    XDP_HTTP_H1_ONLY=1 unshare --net bash scripts/smoke.sh
    XDP_HTTP_H2=1 unshare --net bash scripts/smoke.sh
    XDP_HTTP_H3=1 unshare --net bash scripts/smoke.sh
    echo 'All HTTP/1.1, HTTP/2 and HTTP/3 AF_XDP smoke tests passed'
    exit 0
fi
if [[ ${XDP_HTTP_H2:-0} == 1 || ${XDP_HTTP_H3:-0} == 1 ]]; then
    # The installed runner's persistent fixture environment can be reused as
    # protocols are added, without changing the installed privileged entry point.
    fixture_python=${XDP_HTTP_H3_PYTHON:-${XDP_HTTP_H2_PYTHON:-}}
    if [[ -z $fixture_python && -f /etc/xdp-http-dev.json ]]; then
        fixture_python=$(python3 -c 'import json; print(json.load(open("/etc/xdp-http-dev.json"))["h2_python"])')
    fi
    fixture_python=${fixture_python:-python3}
fi
# Each case owns its network namespace, XDP attachment, and TCP tuples. Closing
# an AF_XDP socket can leave deferred kernel teardown behind on a reused queue.
if [[ $# == 0 ]]; then
    paths=(/ /chunked /close /truncated /reset /stall)
    if [[ ${XDP_HTTP_H2:-0} == 1 ]]; then
        paths=(/ /interim /continuation /trailers /large /truncated /reset /stall
            /length-103 /length-204 /length-trailer /length-continuation
            /length-mixed /valid-204 /valid-304)
        "$fixture_python" -c 'import h2' || {
            echo 'Install scripts/h2-requirements.txt and set XDP_HTTP_H2_PYTHON' >&2
            exit 1
        }
        for fault in eos padding overlong truncated; do
            for field in name value; do
                paths+=("/huffman-$fault-$field" "/huffman-$fault-$field-continuation")
            done
        done
        paths+=(/huffman-trailer /huffman-valid /huffman-raw /huffman-static /huffman-large /huffman-mixed)
    fi
    if [[ ${XDP_HTTP_H3:-0} == 1 ]]; then
        paths=(/ /interim /trailers /large /truncated /reset /stall)
        "$fixture_python" -c 'import aioquic' || {
            echo 'Install scripts/h3-requirements.txt in the fixture venv' >&2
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
    /|/chunked|/close|/interim|/continuation|/trailers|/large|/valid-204|/valid-304|/length-mixed|/huffman-valid|/huffman-raw|/huffman-static|/huffman-large|/huffman-mixed) connections=4 ;;
    /huffman-eos-*|/huffman-padding-*|/huffman-overlong-*|/huffman-truncated-*|/huffman-trailer) connections=2 ;;
    /truncated|/reset|/stall|/length-103|/length-204|/length-trailer|/length-continuation) connections=2 ;;
    *) echo "Unknown test case: $path" >&2; exit 2 ;;
esac
threads=${XDP_HTTP_THREADS:-1}
echo "Testing $path with $threads workers in a fresh network namespace" >&2
# Record the actual per-case executable, including direct smoke.sh invocations.
sha256sum -- "$bin" >&2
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
timeout=1
ready_file=$(mktemp)
if [[ ${XDP_HTTP_H3:-0} == 1 ]]; then
    protocol_args=(--http3 --insecure --server-name localhost --parallel 4)
    if [[ $connections == 4 ]]; then timeout=5; fi
    "$fixture_python" scripts/h3_server.py --ready-file "$ready_file" &
elif [[ ${XDP_HTTP_H2:-0} == 1 ]]; then
    protocol_args=(--http2 --parallel 4)
    "$fixture_python" scripts/h2_server.py &
else
    python3 scripts/server.py &
fi
server_pid=$!
trap 'rm -f "$ready_file"; kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true; ip link del xdp-client 2>/dev/null || true' EXIT
if [[ ${XDP_HTTP_H3:-0} == 1 ]]; then
    for _ in {1..100}; do
        [[ -s $ready_file ]] && break
        kill -0 "$server_pid" || exit 1
        sleep .05
    done
    [[ -s $ready_file ]] || { echo 'H3 fixture did not start' >&2; exit 1; }
else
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
fi
status=0
result=$("$bin" --interface xdp-client --source 198.18.0.1/24 \
    --target 198.18.0.2 --port 8080 --connections "$connections" \
    "${protocol_args[@]}" --threads "$threads" --duration 1 --timeout "$timeout" --path "$path") || status=$?
echo "$result"
python3 scripts/check_smoke.py "$path" "$status" "$threads" <<< "$result"
