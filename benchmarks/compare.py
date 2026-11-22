#!/usr/bin/env python3
"""Run as root. Every trial gets separate client and server network namespaces."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import resource
import statistics
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def run(cmd, **kw):
    return subprocess.run([str(x) for x in cmd], check=True, text=True, **kw)


def parse_result(tool, output):
    if tool == 'shb':
        v = json.loads(output)
        assert v['requests']['errors'] == v['requests']['connectErrors'] == 0, v
        assert v['requests']['ok'] > 0, v
        assert v['statusCodes'] == {'200': v['requests']['ok']}, v
        return {'rps': v['requestsPerSec'], 'completed': v['requests']['ok'],
                'p50_us': v['latencySeconds']['percentiles']['p50'] * 1e6,
                'p99_us': v['latencySeconds']['percentiles']['p99'] * 1e6}
    v = dict(line.split(': ', 1) for line in output.splitlines())
    assert int(v['completed']) > 0, v
    assert int(v['request_errors']) == int(v['connect_errors']) == 0, v
    assert v['started'] == v['completed'] == v['status_2xx'], v
    latency = dict(item.split('=') for item in v['latency_us'].split())
    return {'rps': float(v['rps']), 'completed': int(v['completed']),
            'p50_us': float(latency['p50']), 'p99_us': float(latency['p99'])}


def trial(args):
    if os.readlink('/proc/self/ns/net') == os.readlink('/proc/1/ns/net'):
        raise RuntimeError('trial must run in a fresh network namespace')
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=True)
    os.chmod(out, 0o755)
    log = open(out / 'setup.log', 'w')
    server = None
    holder = subprocess.Popen(['unshare', '--net', 'sleep', '3600'])
    try:
        parent_net = os.readlink('/proc/self/ns/net')
        for _ in range(200):
            if holder.poll() is not None:
                raise RuntimeError('cannot create server namespace')
            if os.readlink(f'/proc/{holder.pid}/ns/net') != parent_net:
                break
            time.sleep(.01)
        else:
            raise RuntimeError('server namespace startup timeout')
        ns = ['nsenter', '-t', str(holder.pid), '-n']
        run(['ip', 'link', 'add', 'bench-client', 'type', 'veth', 'peer', 'name', 'bench-server'])
        run(['ip', 'link', 'set', 'bench-server', 'netns', str(holder.pid)])
        run(['ip', 'link', 'set', 'lo', 'up'])
        run(['ip', 'link', 'set', 'bench-client', 'up'])
        run(ns + ['ip', 'link', 'set', 'lo', 'up'])
        run(ns + ['ip', 'link', 'set', 'bench-server', 'up'])
        run(ns + ['ip', 'addr', 'add', '198.18.0.2/24', 'dev', 'bench-server'])
        # Disable offloads for BOTH clients, not just smoltcp. veth can otherwise
        # deliver CHECKSUM_PARTIAL and oversized GSO packets to AF_XDP.
        for prefix, interface in [([], 'bench-client'), (ns, 'bench-server')]:
            run(prefix + ['ethtool', '-K', interface, 'tx', 'off', 'tso', 'off',
                          'gso', 'off', 'gro', 'off'], stdout=log, stderr=log)
        if args.tool == 'shb':
            run(['ip', 'addr', 'add', '198.18.0.1/24', 'dev', 'bench-client'])
        cpus = args.server_cpus.split(',')
        config = out / 'nginx.conf'
        config.write_text(f'''daemon off;
master_process on;
worker_processes {len(cpus)};
pid {out}/nginx.pid;
error_log stderr error;
events {{ worker_connections 8192; }}
http {{
    access_log off;
    client_body_temp_path {out}/client_temp;
    proxy_temp_path {out}/proxy_temp;
    fastcgi_temp_path {out}/fastcgi_temp;
    uwsgi_temp_path {out}/uwsgi_temp;
    scgi_temp_path {out}/scgi_temp;
    keepalive_timeout 60s;
    keepalive_requests 100000000;
    server {{
        listen 198.18.0.2:8080 reuseport;
        location / {{ default_type text/plain; return 200 "hello"; }}
    }}
}}
''')
        server_log = open(out / 'server.log', 'w')
        server = subprocess.Popen(ns + ['taskset', '-c', args.server_cpus,
                                  args.nginx, '-e', 'stderr', '-p', str(out) + '/', '-c', str(config)],
                                  stdout=server_log, stderr=server_log)
        probe = "import socket; socket.create_connection(('198.18.0.2',8080),.1).close()"
        for _ in range(100):
            if server.poll() is not None:
                raise RuntimeError(f'nginx failed: see {out}/server.log')
            if subprocess.run(ns + [sys.executable, '-c', probe],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                break
            time.sleep(.02)
        else:
            raise RuntimeError('nginx readiness timeout')
        if args.tool == 'shb':
            command = [args.shb, '-t', '1', '-c', str(args.connections), '-z', f'{args.duration}s',
                       '--timeout', '5s', '-j', '-H', 'Host: bench.test',
                       '-H', 'User-Agent: xdp-http/0.1', '-H', 'Accept: */*',
                       'http://198.18.0.2:8080/']
        else:
            command = [args.xdp, '--interface', 'bench-client', '--source', '198.18.0.1/24',
                       '--target', '198.18.0.2', '--port', '8080', '--host', 'bench.test',
                       '--connections', str(args.connections), '--duration', str(args.duration),
                       '--timeout', '5']
        command = ['taskset', '-c', str(args.client_cpu)] + command
        (out / 'command.json').write_text(json.dumps(command, indent=2))
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        with open(out / 'stderr.log', 'w') as errors:
            result = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=errors, timeout=args.duration + 20)
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        (out / 'stdout.log').write_text(result.stdout)
        if result.returncode:
            raise RuntimeError(f'{args.tool} exited {result.returncode}; see {out}/stderr.log and stdout.log')
        values = parse_result(args.tool, result.stdout)
        values.update(tool=args.tool, connections=args.connections,
                      client_cpu_seconds=(after.ru_utime + after.ru_stime - before.ru_utime - before.ru_stime))
        (out / 'result.json').write_text(json.dumps(values, indent=2))
        print(json.dumps(values), flush=True)
    finally:
        if server is not None:
            server.terminate()
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
        holder.terminate()
        holder.wait()
        log.close()


def benchmark(args):
    if os.geteuid() != 0:
        raise SystemExit('Run with sudo: this benchmark creates isolated network namespaces.')
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=False)
    metadata = {'arguments': vars(args), 'kernel': os.uname().release,
                'binaries': {p: hashlib.sha256(Path(p).read_bytes()).hexdigest()
                             for p in [args.shb, args.xdp]},
                'shb_git_head': run(['git', '-c', f'safe.directory={ROOT.parent / "shb"}', '-C', ROOT.parent / 'shb', 'rev-parse', 'HEAD'],
                                    stdout=subprocess.PIPE).stdout.strip(),
                'shb_dirty': run(['git', '-c', f'safe.directory={ROOT.parent / "shb"}', '-C', ROOT.parent / 'shb', 'diff', '--stat'],
                                 stdout=subprocess.PIPE).stdout,
                'shb_fd_table_sha256': hashlib.sha256((ROOT.parent / 'shb/src/fd_table.rs').read_bytes()).hexdigest(),
                'nginx_version': run([args.nginx, '-v'], capture_output=True).stderr.strip()}
    (out / 'metadata.json').write_text(json.dumps(metadata, indent=2))
    results = []
    for c in [1, 16, 64, 256]:
        # One discarded warmup per tool, then alternating order in each round.
        for repeat in range(args.repeats + 1):
            order = ['shb', 'xdp'] if repeat % 2 == 0 else ['xdp', 'shb']
            for tool in order:
                trial_out = out / f'c{c}-r{repeat}-{tool}'
                print(f'c={c} round={repeat} tool={tool}' + (' (warmup)' if repeat == 0 else ''), flush=True)
                command = ['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                           '--trial', '--tool', tool, '--connections', str(c),
                           '--duration', str(1 if repeat == 0 else args.duration),
                           '--output', str(trial_out), '--shb', args.shb, '--xdp', args.xdp,
                           '--nginx', args.nginx, '--client-cpu', str(args.client_cpu),
                           '--server-cpus', args.server_cpus]
                run(command, timeout=(1 if repeat == 0 else args.duration) + 40)
                if repeat:
                    results.append(json.loads((trial_out / 'result.json').read_text()))
    (out / 'results.json').write_text(json.dumps(results, indent=2))
    lines = ['# shb vs xdp-http', '', 'HTTP/1.1 keep-alive, 5-byte body, nginx over veth.',
             f'One client CPU; {args.duration}s × {args.repeats} trials; median RPS.', '',
             '| Connections | shb RPS | xdp-http RPS | shb / xdp-http |',
             '| ---: | ---: | ---: | ---: |']
    for c in [1, 16, 64, 256]:
        med = {tool: statistics.median(v['rps'] for v in results
                                     if v['tool'] == tool and v['connections'] == c)
               for tool in ['shb', 'xdp']}
        lines.append(f"| {c} | {med['shb']:,.0f} | {med['xdp']:,.0f} | {med['shb']/med['xdp']:.2f}× |")
    lines += ['', 'AF_XDP uses generic/SKB + copy. These results do not measure native XDP or hardware zero-copy.',
              'Both client CPUs are pinned identically; nginx runs on separate cores. Offloads are disabled for both.',
              'Fresh namespaces per trial avoid tuple and AF_XDP queue reuse. Warmups use a separate process/namespace.',
              'RPS includes startup and final response drain as reported by each tool. Latency definitions may differ.',
              'Client CPU seconds include its threads but not all softirq/server work. This is a WSL/veth comparison, not a physical-NIC benchmark.']
    (out / 'SUMMARY.md').write_text('\n'.join(lines) + '\n')
    print('\n'.join(lines), flush=True)
    # Make generated results editable by the invoking developer after sudo.
    if 'SUDO_UID' in os.environ:
        for path in [out, *out.rglob('*')]:
            os.chown(path, int(os.environ['SUDO_UID']), int(os.environ['SUDO_GID']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--trial', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--tool', choices=['shb', 'xdp'])
    parser.add_argument('--connections', type=int, default=64)
    parser.add_argument('--duration', type=int, default=5)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--client-cpu', type=int, default=2)
    parser.add_argument('--server-cpus', default='4,6')
    parser.add_argument('--shb', default=str(ROOT.parent / 'shb/target/release/shb'))
    parser.add_argument('--xdp', default='/usr/local/bin/xdp-http')
    parser.add_argument('--nginx', default='/usr/sbin/nginx')
    parser.add_argument('--output', default=str(ROOT / 'benchmark-results' / time.strftime('%Y%m%d-%H%M%S')))
    args = parser.parse_args()
    if args.duration < 1 or args.repeats < 1:
        parser.error('duration and repeats must be positive')
    if args.trial:
        trial(args)
    else:
        benchmark(args)
