"""Run a persistent local cluster in the foreground."""
from pathlib import Path
import signal
import sys
import time

from cluster import Cluster

size = int(sys.argv[2]) if len(sys.argv) > 2 else 3
if size not in (1, 3, 5):
    raise SystemExit("usage: python3 tests/run.py [build-dir [1|3|5]]")
root = Path(f"data-{size}-nodes")
root.mkdir(exist_ok=True)
cluster = Cluster(sys.argv[1] if len(sys.argv) > 1 else "build", size, root, 5000, 256)
signal.signal(signal.SIGTERM, signal.default_int_handler)
try:
    cluster.start()
    leader = cluster.leader()
    print(f"Leader {leader} on 127.0.0.1:{4999 + leader}. Ctrl-C to stop.", flush=True)
    while all(p.poll() is None for p in cluster.processes.values()):
        time.sleep(.25)
except KeyboardInterrupt:
    pass
finally:
    cluster.stop()
