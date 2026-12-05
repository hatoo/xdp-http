"""Terminal loss observations, never throughput evidence or inferred zeros."""
import json
from pathlib import Path
import subprocess

XDP_COUNTERS = ('rx_dropped', 'rx_invalid_descs', 'tx_invalid_descs', 'rx_ring_full',
                'rx_fill_ring_empty_descs', 'tx_ring_empty_descs')
UDP_COUNTERS = ('InDatagrams', 'NoPorts', 'InErrors', 'OutDatagrams', 'RcvbufErrors',
                'SndbufErrors', 'InCsumErrors', 'IgnoredMulti', 'MemErrors')
LINK_COUNTERS = ('packets', 'bytes', 'errors', 'dropped', 'over_errors', 'missed_errors',
                 'fifo_errors', 'carrier_errors', 'collisions')


def udp_snmp(text):
    rows = [line.split()[1:] for line in text.splitlines() if line.startswith('Udp:')]
    if len(rows) != 2 or len(rows[0]) != len(rows[1]) or len(set(rows[0])) != len(rows[0]):
        raise ValueError('missing or malformed UDP SNMP record')
    values = dict(zip(rows[0], map(int, rows[1])))
    if any(value < 0 for value in values.values()):
        raise ValueError('negative UDP counter')
    return {key: values.get(key) for key in UDP_COUNTERS}


def link_stats(text, interface):
    rows = json.loads(text)
    if len(rows) != 1 or rows[0]['ifname'] != interface:
        raise ValueError('wrong interface in link snapshot')
    # Explicitly prefer 64-bit counters. A missing stats64 is an unknown, not a
    # zero or a silently substituted, possibly wrapping 32-bit observation.
    stats = rows[0].get('stats64', {})
    result = {f'{direction}_{key}': stats.get(direction, {}).get(key)
              for direction in ('rx', 'tx') for key in LINK_COUNTERS}
    if any(v is not None and (type(v) is not int or v < 0) for v in result.values()):
        raise ValueError('invalid link counter')
    return result


def snapshot():
    result = {}
    for name, read, parse in [
        ('udp', lambda: Path('/proc/net/snmp').read_text(), udp_snmp),
        *[(interface,
           lambda interface=interface: subprocess.check_output(
               ['ip', '-j', '-s', '-s', 'link', 'show', 'dev', interface], text=True,
               stderr=subprocess.STDOUT),
           lambda text, interface=interface: link_stats(text, interface))
          for interface in ('xdp-client', 'xdp-server')],
    ]:
        try:
            raw = read()
            result[name] = dict(raw=raw, counters=parse(raw), error=None)
        except (OSError, ValueError, KeyError, subprocess.SubprocessError) as error:
            result[name] = dict(counters=None, error=repr(error))
    # Retain the peer socket's per-socket drop/queue observation while it is
    # still alive, as well as the namespace totals. Interpretation is separate.
    try:
        result['udp_sockets'] = dict(raw=Path('/proc/net/udp').read_text(), error=None)
    except OSError as error:
        result['udp_sockets'] = dict(raw=None, error=repr(error))
    return result


def deltas(before, after):
    result = {}
    for source, names in [('udp', UDP_COUNTERS),
                          *[(interface, tuple(f'{d}_{key}' for d in ('rx', 'tx') for key in LINK_COUNTERS))
                            for interface in ('xdp-client', 'xdp-server')]]:
        start = before[source]['counters'] or {}
        end = after[source]['counters'] or {}
        result[source] = {}
        for name in names:
            a, b = start.get(name), end.get(name)
            # Resets/wraps are unknown. Keep both original snapshots to explain.
            result[source][name] = b-a if a is not None and b is not None and b >= a else None
    return result


def xdp_statistics(stderr, workers):
    prefix = 'XDP_LOSS_DIAGNOSTICS '
    rows = [json.loads(line[len(prefix):]) for line in stderr.splitlines() if line.startswith(prefix)]
    if len(rows) != workers or {r['worker'] for r in rows} != set(range(workers)):
        raise ValueError('missing/duplicate terminal worker socket snapshot')
    for row in rows:
        if row['queue'] != row['worker']:
            raise ValueError('unexpected queue identity')
        for name in ('free_tx', 'pending_tx', 'refill', 'packets'):
            if type(row[name]) is not int or row[name] < 0:
                raise ValueError('invalid terminal queue length')
        stats = row['socket']
        length, errno = stats['returned_bytes'], stats['errno']
        if errno is None:
            if type(length) is not int or not 0 <= length <= 48:
                raise ValueError('invalid returned socket structure length')
        elif type(errno) is not int or errno <= 0 or length is not None:
            raise ValueError('invalid syscall error')
        for index, name in enumerate(XDP_COUNTERS):
            known = errno is None and length >= (index+1)*8
            value = stats[name]
            if ((known and (type(value) is not int or value < 0))
                    or (not known and value is not None)):
                raise ValueError('fabricated or missing socket counter')
    return sorted(rows, key=lambda r: r['worker'])
