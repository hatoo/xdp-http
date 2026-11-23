#!/usr/bin/env python3
"""Diagnostic wrapper: preserve fixture argv, forward signals and report CPU."""
import json
import os
import resource
import signal
import subprocess
import sys
import time

start = time.monotonic()
child = subprocess.Popen([os.environ['XDP_HTTP_REAL_PYTHON'], *sys.argv[1:]])


def forward(signum, _frame):
    try:
        child.send_signal(signum)
    except ProcessLookupError:
        pass


signal.signal(signal.SIGTERM, forward)
signal.signal(signal.SIGINT, forward)
status = child.wait()
usage = resource.getrusage(resource.RUSAGE_CHILDREN)
print('FIXTURE_RESOURCE ' + json.dumps(dict(argv=sys.argv[1:], status=status,
      wall_seconds=time.monotonic() - start, user_seconds=usage.ru_utime,
      system_seconds=usage.ru_stime, max_rss_kib=usage.ru_maxrss,
      available_cpus=sorted(os.sched_getaffinity(0)))), file=sys.stderr, flush=True)
sys.exit(status if status >= 0 else 128 - status)
