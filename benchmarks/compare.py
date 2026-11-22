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


def parse_result(tool, output, threads=None):
    if tool == 'shb':
        v = json.loads(output)
        if threads is not None:
            assert v['threads'] == threads, v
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
    if threads is not None:
        assert int(v['threads']) == threads and int(v['dispatch_drops']) == 0, v
        assert all(int(v[f'worker_{i}_completed']) > 0 for i in range(threads)), v
        assert sum(int(v[f'worker_{i}_completed']) for i in range(threads)) == int(v['completed']), v
    latency = dict(item.split('=') for item in v['latency_us'].split())
    return {'rps': float(v['rps']), 'completed': int(v['completed']),
            'p50_us': float(latency['p50']), 'p99_us': float(latency['p99']),
            'forwarded_packets': int(v.get('forwarded_packets', 0)),
            'dispatch_drops': int(v.get('dispatch_drops', 0))}


def client_command(args, client_cpus):
    if args.tool == 'shb':
        cmd = [args.shb, '-t', str(args.threads), '-c', str(args.connections), '-z', f'{args.duration}s',
               '--timeout', '5s', '-j']
        if args.protocol == 'h1':
            cmd += ['-H', 'Host: bench.test', '-H', 'User-Agent: xdp-http/0.1', '-H', 'Accept: */*']
        else:
            cmd += ['--http2' if args.protocol == 'h2' else '--http3', '-p', str(args.parallel)]
        if args.shb_batch_linger is not None:
            cmd += ['--batch-linger', str(args.shb_batch_linger)]
        cmd += [('https' if args.protocol == 'h3' else 'http') + '://198.18.0.2:8080/']
    else:
        cmd = [args.xdp, '--interface', 'bench-client', '--source', '198.18.0.1/24',
               '--target', '198.18.0.2', '--port', '8080', '--connections', str(args.connections),
               '--duration', str(args.duration), '--timeout', '5', '--threads', str(args.threads), '--cpus', client_cpus]
        if args.protocol == 'h1':
            cmd += ['--host', 'bench.test']
        else:
            cmd += ['--http2' if args.protocol == 'h2' else '--http3', '--parallel', str(args.parallel)]
            if args.protocol == 'h3':
                cmd += ['--insecure', '--server-name', '198.18.0.2']
    return cmd


def trial(args):
    if not args.parent_netns or os.readlink('/proc/self/ns/net') == args.parent_netns:
        raise RuntimeError('trial must run in a fresh network namespace')
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    needed = args.connections * 2 + 4096
    if soft < needed:
        if hard != resource.RLIM_INFINITY and hard < needed:
            raise RuntimeError(f'RLIMIT_NOFILE hard limit {hard} is below required {needed}')
        resource.setrlimit(resource.RLIMIT_NOFILE, (needed, hard))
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
        run(['ip', 'link', 'add', 'bench-client', 'numrxqueues', args.threads, 'numtxqueues', args.threads,
             'type', 'veth', 'peer', 'name', 'bench-server', 'numrxqueues', args.threads, 'numtxqueues', args.threads])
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
        if args.server == 'hfast':
            server_command = ns + [args.hfast, '--tcp', '0' if args.protocol == 'h3' else '8080',
                                   '--quic', '8080' if args.protocol == 'h3' else '0',
                                   '--threads', str(len(cpus)), '--max-streams', str(args.parallel)]
        else:
            server_command = ns + ['taskset', '-c', args.server_cpus,
                                  args.nginx, '-e', 'stderr', '-p', str(out) + '/', '-c', str(config)]
        (out / 'server-command.json').write_text(json.dumps(server_command, indent=2))
        server = subprocess.Popen(server_command, stdout=server_log, stderr=server_log)
        probe = "import socket; socket.create_connection(('198.18.0.2',8080),.1).close()"
        if args.protocol == 'h3':
            probe = "from pathlib import Path; assert any(line.split()[1].endswith(':1F90') for line in Path('/proc/net/udp').read_text().splitlines()[1:])"
        for _ in range(100):
            if server.poll() is not None:
                raise RuntimeError(f'{args.server} failed: see {out}/server.log')
            if subprocess.run(ns + [sys.executable, '-c', probe],
                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL).returncode == 0:
                break
            time.sleep(.02)
        else:
            raise RuntimeError('server readiness timeout')
        if args.server == 'hfast':
            placement = pin_hfast_workers(server.pid, [int(cpu) for cpu in cpus], args.protocol)
            (out / 'server-affinity.json').write_text(json.dumps(placement, indent=2))
        client_cpus = ','.join(args.client_cpus.split(',')[:args.threads])
        command = client_command(args, client_cpus)
        command = ['taskset', '-c', client_cpus] + command
        (out / 'command.json').write_text(json.dumps(command, indent=2))
        server_before = process_cpu_seconds(server.pid) if args.server == 'hfast' else None
        threads_before = thread_cpu_seconds(server.pid, placement) if args.server == 'hfast' else None
        before = resource.getrusage(resource.RUSAGE_CHILDREN)
        with open(out / 'stderr.log', 'w') as errors:
            result = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=errors, timeout=args.duration + 20)
        after = resource.getrusage(resource.RUSAGE_CHILDREN)
        (out / 'stdout.log').write_text(result.stdout)
        if result.returncode:
            raise RuntimeError(f'{args.tool} exited {result.returncode}; see {out}/stderr.log and stdout.log')
        values = parse_result(args.tool, result.stdout, args.threads)
        if args.server == 'hfast':
            values['server_cpu_seconds'] = process_cpu_seconds(server.pid) - server_before
            thread_after = thread_cpu_seconds(server.pid, placement)
            values['server_thread_cpu_seconds'] = {tid: round(thread_after[tid] - before, 4) for tid, before in threads_before.items()}
            actual = {tid: sorted(os.sched_getaffinity(int(tid))) for tid in placement}
            if actual != placement:
                raise RuntimeError(f'hfast changed affinity during measurement: {actual}')
        values.update(tool=args.tool, threads=args.threads, connections=args.connections,
                      protocol=args.protocol, parallel=args.parallel,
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


def process_cpu_seconds(pid):
    # /proc/PID/stat includes all threads; fields after the final ')' start at 3.
    fields = Path(f'/proc/{pid}/stat').read_text().rsplit(')', 1)[1].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf('SC_CLK_TCK')


def thread_cpu_seconds(pid, placement):
    ticks = os.sysconf('SC_CLK_TCK')
    values = {}
    for tid in placement:
        fields = Path(f'/proc/{pid}/task/{tid}/stat').read_text().rsplit(')', 1)[1].split()
        values[tid] = (int(fields[11]) + int(fields[12])) / ticks
    return values


def pin_hfast_workers(pid, cpus, protocol="h1"):
    # hfast unconditionally pins worker i to CPU i, overriding its parent's mask.
    # Wait for all TCP workers to finish that initialization before remapping.
    for _ in range(200):
        tasks = sorted(Path(f'/proc/{pid}/task').iterdir())
        masks = {task.name: sorted(os.sched_getaffinity(int(task.name))) for task in tasks}
        workers = {tid: mask for tid, mask in masks.items() if len(mask) == 1 and mask[0] < len(cpus)}
        expected_tasks = len(cpus) + (2 if protocol == 'h3' else 0)
        if len(masks) == expected_tasks and sorted(workers.values()) == [[i] for i in range(len(cpus))]:
            placement = {tid: [cpus[mask[0]]] if tid in workers else cpus for tid, mask in masks.items()}
            for tid, mask in placement.items():
                os.sched_setaffinity(int(tid), mask)
            if any(sorted(os.sched_getaffinity(int(tid))) != mask for tid, mask in placement.items()):
                raise RuntimeError('hfast affinity verification failed')
            return placement
        time.sleep(.01)
    raise RuntimeError(f'hfast workers did not reach the expected initial affinity: {masks}')


def git_record(directory):
    git = ['git', '-c', f'safe.directory={directory}', '-C', directory]
    return {'head': run(git + ['rev-parse', 'HEAD'], stdout=subprocess.PIPE).stdout.strip(),
            'diff': run(git + ['diff'], stdout=subprocess.PIPE).stdout,
            'status': run(git + ['status', '--short', '--untracked-files=no'], stdout=subprocess.PIPE).stdout}


def summarize(args, results):
    body = '13-byte' if args.server == 'hfast' else '5-byte'
    protocol = getattr(args, 'protocol', 'h1')
    label = {'h1': 'HTTP/1.1 keep-alive', 'h2': 'HTTP/2 cleartext', 'h3': 'HTTP/3 QUIC v1 + TLS 1.3'}[protocol]
    lines = ['# shb vs xdp-http', '', f'{label}, {body} body, {args.server} over veth.',
             f'{args.duration}s × {args.repeats} trials per configuration; median RPS.', '',
             '| Workers | Connections | shb RPS | xdp-http RPS | xdp-http / shb |',
             '| ---: | ---: | ---: | ---: | ---: |']
    for threads, c in sorted({(v['threads'], v['connections']) for v in results}):
        samples = {tool: [v['rps'] for v in results
                           if v['tool'] == tool and v['connections'] == c and v['threads'] == threads]
                   for tool in ['shb', 'xdp']}
        med = {tool: statistics.median(values) if len(values) == args.repeats else None
               for tool, values in samples.items()}
        shb = f"{med['shb']:,.0f}" if med['shb'] is not None else 'invalid/incomplete'
        xdp = f"{med['xdp']:,.0f}" if med['xdp'] is not None else 'invalid/incomplete'
        ratio = f"{med['xdp']/med['shb']:.2f}×" if all(v is not None for v in med.values()) else '—'
        lines.append(f"| {threads} | {c} | {shb} | {xdp} | {ratio} |")
    lines += ['', 'AF_XDP uses generic/SKB + copy. Native XDP and hardware zero-copy are not measured.',
              f'Client CPU pool: {args.client_cpus}; server CPUs: {args.server_cpus}.',
              'Both clients use the same allowed CPUs and worker count. xdp-http pins individual workers; shb uses OS scheduling within that mask.',
              'Both use the same veth queue count, with offloads disabled. Fresh namespaces are created per trial.',
              'Warmups use separate processes/namespaces. RPS includes startup and final response drain as reported by each tool.',
              'Client CPU seconds exclude server work and some softirq work. Server CPU seconds are also recorded for hfast.',
              ('hfast UDP uses address-hash reuseport; server-worker utilization may be uneven.' if protocol == 'h3' else 'hfast retains its CPU-modulo reuseport steering, so server-worker utilization may be uneven.'),
              'This is a WSL/veth comparison, not a physical-NIC benchmark.']
    if protocol != 'h1':
        lines += [f"Concurrent streams per connection: {args.parallel}; same GET authority/path and no extra headers.",
                  f"shb --batch-linger: {args.shb_batch_linger if args.shb_batch_linger is not None else 'default'} microseconds.",
                  'Latency definitions differ; CPU placement and server load distribution may also affect results.']
    if protocol == 'h3':
        lines += ['Certificate chain/name verification is disabled on both clients for the self-signed server.',
                  'shb skips handshake signature verification too; xdp-http still verifies signatures.',
                  'hfast UDP uses address-hash reuseport, not TCP CPU-modulo steering.',
                  'Client QUIC implementations share shb ancestry; this also compares their different I/O and scheduling paths.']
    return '\n'.join(lines) + '\n'


def benchmark(args):
    if os.geteuid() != 0:
        raise SystemExit('Run with sudo: this benchmark creates isolated network namespaces.')
    out = Path(args.output).resolve()
    out.mkdir(parents=True, exist_ok=False)
    try:
        server_binary = args.hfast if args.server == 'hfast' else args.nginx
        metadata = {'arguments': vars(args), 'kernel': os.uname().release,
                    'cpu_topology': run(['lscpu', '-e=CPU,CORE,SOCKET,ONLINE'], stdout=subprocess.PIPE).stdout,
                    'binaries': {p: hashlib.sha256(Path(p).read_bytes()).hexdigest()
                                 for p in [args.shb, args.xdp, server_binary]},
                    'shb': git_record(ROOT.parent / 'shb'),
                    'xdp': git_record(ROOT),
                    'shb_fd_table_sha256': hashlib.sha256((ROOT.parent / 'shb/src/fd_table.rs').read_bytes()).hexdigest()}
        if args.server == 'hfast':
            metadata['hfast'] = git_record(ROOT.parent / 'hfast')
        else:
            metadata['nginx_version'] = run([args.nginx, '-v'], capture_output=True).stderr.strip()
        (out / 'metadata.json').write_text(json.dumps(metadata, indent=2))
        results = []
        failures = []
        for threads in args.thread_counts:
            for c in args.connection_counts:
                if c < threads:
                    continue
                for repeat in range(args.repeats + 1):
                    order = ['shb', 'xdp'] if repeat % 2 == 0 else ['xdp', 'shb']
                    for tool in order:
                        trial_out = out / f't{threads}-c{c}-r{repeat}-{tool}'
                        print(f't={threads} c={c} round={repeat} tool={tool}' + (' (warmup)' if repeat == 0 else ''), flush=True)
                        command = ['unshare', '--net', sys.executable, str(Path(__file__).resolve()),
                                   '--trial', '--parent-netns', os.readlink('/proc/self/ns/net'), '--tool', tool, '--connections', str(c), '--threads', str(threads),
                                   '--duration', str(1 if repeat == 0 else args.duration), '--server', args.server,
                                   '--output', str(trial_out), '--shb', args.shb, '--xdp', args.xdp,
                                   '--nginx', args.nginx, '--hfast', args.hfast, '--client-cpus', args.client_cpus,
                                   '--server-cpus', args.server_cpus, '--protocol', args.protocol, '--parallel', str(args.parallel)]
                        if args.shb_batch_linger is not None:
                            command += ['--shb-batch-linger', str(args.shb_batch_linger)]
                        try:
                            run(command, timeout=(1 if repeat == 0 else args.duration) + 40)
                        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
                            if not args.continue_on_error:
                                raise
                            failures.append({'threads': threads, 'connections': c, 'tool': tool,
                                             'round': repeat, 'error': str(error), 'logs': str(trial_out)})
                            (out / 'failures.json').write_text(json.dumps(failures, indent=2))
                            print(f'REJECTED t={threads} c={c} {tool} round={repeat}; see {trial_out}', flush=True)
                            continue
                        if repeat:
                            results.append(json.loads((trial_out / 'result.json').read_text()))
                            (out / 'results.json').write_text(json.dumps(results, indent=2))
        (out / 'results.json').write_text(json.dumps(results, indent=2))
        summary = summarize(args, results)
        if failures:
            summary += f'\nRejected trials: {len(failures)}; see failures.json. Only configurations with all measured trials accepted have a median.\n'
        (out / 'SUMMARY.md').write_text(summary)
        print(summary, flush=True)
        print(f'Results: {out}', flush=True)
    finally:
        if 'SUDO_UID' in os.environ:
            for path in [out, *out.rglob('*')]:
                os.chown(path, int(os.environ['SUDO_UID']), int(os.environ['SUDO_GID']))


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--trial', action='store_true', help=argparse.SUPPRESS)
    parser.add_argument('--parent-netns', help=argparse.SUPPRESS)
    parser.add_argument('--tool', choices=['shb', 'xdp'])
    parser.add_argument('--connections', type=int, default=64)
    parser.add_argument('--duration', type=int, default=5)
    parser.add_argument('--repeats', type=int, default=3)
    parser.add_argument('--continue-on-error', action='store_true', help='Record rejected trials and continue; never rank incomplete configurations')
    parser.add_argument('--server', choices=['nginx', 'hfast'], default='nginx')
    parser.add_argument('--protocol', choices=['h1', 'h2', 'h3'], default='h1')
    parser.add_argument('--parallel', type=int, default=32)
    parser.add_argument('--shb-batch-linger', type=int, help='Override shb completion batching delay in microseconds')
    parser.add_argument('--threads', type=int, default=1, help=argparse.SUPPRESS)
    parser.add_argument('--thread-counts', type=lambda v: [int(n) for n in v.split(',')])
    parser.add_argument('--connection-counts', type=lambda v: [int(n) for n in v.split(',')], default=[1,16,64,256])
    parser.add_argument('--client-cpu', type=int, help='Single CPU (legacy option)')
    parser.add_argument('--client-cpus')
    parser.add_argument('--server-cpus')
    parser.add_argument('--shb', default=str(ROOT.parent / 'shb/target/release/shb'))
    parser.add_argument('--xdp', default=str(ROOT / 'target/release/xdp-http'))
    parser.add_argument('--hfast', default=str(ROOT.parent / 'hfast/target/release/hfast'))
    parser.add_argument('--nginx', default='/usr/sbin/nginx')
    parser.add_argument('--output', default=str(ROOT / 'benchmark-results' / time.strftime('%Y%m%d-%H%M%S')))
    args = parser.parse_args()
    if args.protocol != 'h1' and args.server != 'hfast':
        parser.error('H2/H3 comparisons currently require --server hfast')
    if not 1 <= args.parallel <= 4096 or (args.shb_batch_linger is not None and not 1 <= args.shb_batch_linger <= 1000000):
        parser.error('invalid parallel or batch-linger value')
    args.thread_counts = args.thread_counts or ([1,2] if args.server == 'hfast' else [1])
    args.client_cpus = args.client_cpus or (str(args.client_cpu) if args.client_cpu is not None else ('8,10' if args.server == 'hfast' else '2'))
    args.server_cpus = args.server_cpus or ('0,2,4,6' if args.server == 'hfast' else '4,6')
    client_cpus = [int(cpu) for cpu in args.client_cpus.split(',')]
    server_cpus = [int(cpu) for cpu in args.server_cpus.split(',')]
    allowed = os.sched_getaffinity(0)
    if (not set(client_cpus + server_cpus) <= allowed or set(client_cpus) & set(server_cpus)
            or len(set(client_cpus)) != len(client_cpus) or len(set(server_cpus)) != len(server_cpus)):
        parser.error('CPU lists must be distinct, disjoint, and within the allowed affinity mask')
    counts = [args.threads] if args.trial else args.thread_counts
    if min(counts) < 1 or max(counts) > min(64, len(client_cpus)):
        parser.error('provide at least one client CPU for each worker (maximum 64 workers)')
    if any(c < 1 or c > 32000 for c in args.connection_counts) or (args.trial and args.connections < args.threads):
        parser.error('invalid connection counts')
    if args.duration < 1 or args.repeats < 1:
        parser.error('duration and repeats must be positive')
    if args.trial:
        trial(args)
    else:
        benchmark(args)
