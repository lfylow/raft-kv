"""Linux loopback benchmark. Keep the temporary WAL on the measured filesystem."""
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from pathlib import Path
import subprocess
import sys
import tempfile
import time

from cluster import Cluster, request

clock = time.perf_counter
build = Path(sys.argv[1])
count = int(sys.argv[2]) if len(sys.argv) > 2 else 500
value = "v" * 128


def info(path, field):
    return next(s.split(":", 1)[1].strip() for s in Path(path).read_text().splitlines()
                if s.startswith(field))


def wal(c):
    return sum(f.stat().st_size for f in c.root.glob("*/raft.wal"))


def workload(c, leader, mode, clients):
    def worker(client):
        samples, errors, timeouts = [], 0, 0
        with c.connect(leader) as sock:
            for i in range(client, count, clients):
                read = mode == "GET" or (mode == "mixed" and i % 2)
                cmd = "GET key" if read else "SET key " + value
                start = clock()
                try:
                    reply = request(sock, cmd)
                except (TimeoutError, OSError):
                    reply = "ERR unknown"
                samples.append(1000 * (clock() - start))
                errors += reply != ("VALUE " + value if read else "OK")
                timeouts += reply == "ERR unknown"
        return samples, errors, timeouts

    before = wal(c)
    start = clock()
    with ThreadPoolExecutor(clients) as pool:
        results = list(pool.map(worker, range(clients)))
    seconds = clock() - start
    latency = sorted(t for samples, _, _ in results for t in samples)
    rss = max(int(info(f"/proc/{p.pid}/status", "VmHWM").split()[0])
              for p in c.processes.values())
    print(c.size, mode, clients, f"{seconds:.3f}", round(count / seconds),
          *(f"{latency[ceil(count * q) - 1]:.3f}" for q in (.5, .95, .99)),
          sum(r[1] for r in results), sum(r[2] for r in results), rss, before, wal(c), flush=True)


def recovery(c, n):
    for i in range(n):
        assert c.call(1, f"SET r{i} {value}") == "OK"
    state = c.status(1)
    c.stop(kill=True)
    start = clock()
    c.start()
    while True:
        try:
            if c.call(1, f"LOCAL r{n - 1}") == "VALUE " + value:
                break
        except OSError:
            pass
        if clock() - start > 5:
            raise TimeoutError("restart")
        time.sleep(.001)
    print("restart ms", round((clock() - start) * 1000, 2), "base", state["base"],
          "last", state["last"], "bytes", wal(c))
    c.leader()


print(info("/proc/cpuinfo", "model name"), info("/proc/meminfo", "MemTotal"))
cache = build / "CMakeCache.txt"
compiler = info(cache, "CMAKE_CXX_COMPILER:").split("=")[1]
print(subprocess.check_output([compiler, "--version"], text=True).splitlines()[0],
      info(cache, "CMAKE_BUILD_TYPE:").split("=")[1], "ops", count, "value", len(value))
print("nodes mode clients seconds ops/s p50 p95 p99 errors unknown peakKiB bytesBefore bytesAfter")
for size in (1, 3):
    with tempfile.TemporaryDirectory(dir=".") as root:
        c = Cluster(build, size, root, interval=256)
        try:
            c.start()
            leader = c.leader()
            if size == 1:
                recovery(c, 120)
                recovery(c, 134)
            workload(c, leader, "SET", 1)
            workload(c, leader, "GET", 1)
            if size == 3:
                workload(c, leader, "SET", 4)
                workload(c, leader, "mixed", 4)
                start = clock()
                c.stop(leader, kill=True)
                new = c.leader()
                assert c.call(new, "GET key") == "VALUE " + value
                print("failover ms", round((clock() - start) * 1000, 2))
                for i in range(300):
                    assert c.call(new, f"SET lag {i}") == "OK"
                start = clock()
                c.start(leader)
                c.converge("lag", "VALUE 299")
                print("catch-up ms", round((clock() - start) * 1000, 2))
        finally:
            c.stop()
