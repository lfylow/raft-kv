"""Isolated TCP clusters, with one data directory per process."""
import concurrent.futures
import contextlib
import functools
from pathlib import Path
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

HOST = "127.0.0.1"


def ports(count):
    for base in range(17500 + count * 1000, 18500 + count * 1000, 13):
        with contextlib.ExitStack() as stack:
            try:
                for port in range(base, base + count * 2):
                    sock = stack.enter_context(socket.socket())
                    sock.bind((HOST, port))
                return base
            except OSError:
                continue
    raise RuntimeError("no available port range")


def request(sock, cmd):
    data = cmd.encode()
    sock.sendall(struct.pack("!I", len(data)) + data)

    def read(n):
        buf = bytearray()
        while len(buf) < n:
            block = sock.recv(n - len(buf))
            if not block:
                raise ConnectionError("unexpected EOF")
            buf.extend(block)
        return buf

    length, = struct.unpack("!I", read(4))
    if length > 8208:
        raise ValueError(length)
    return read(length).decode()


def until(check, timeout=8):
    end = time.monotonic() + timeout
    last = None
    while time.monotonic() < end:
        try:
            last = check()
            if last:
                return last
        except OSError as exc:
            last = exc
        time.sleep(.025)
    raise AssertionError(f"condition timed out: {check}, last={last}")


class Cluster:
    def __init__(self, build, size, root, base=None, interval=8):
        self.build, self.size, self.root = Path(build), size, Path(root)
        self.base, self.interval = base or ports(size), interval
        self.nodes = range(1, size + 1)
        self.processes = {}

    def start(self, *nodes):
        for i in nodes or self.nodes:
            if i in self.processes:
                continue
            self.processes[i] = subprocess.Popen([
                self.build / "raftkv_server", str(self.base), str(self.size),
                str(i), self.root / str(i), str(self.interval)])

    def stop(self, *nodes, kill=False):
        failed = []
        for i in nodes or list(self.processes):
            p = self.processes.pop(i)
            if p.poll() is None:
                p.kill() if kill else p.terminate()
            try:
                code = p.wait(4)
            except subprocess.TimeoutExpired:
                p.kill()
                code = p.wait()
            if code != (-9 if kill else 0):
                failed.append((i, code))
        if failed:
            raise RuntimeError(f"unexpected server exit: {failed}")

    def signal(self, sig, *nodes):
        for i in nodes:
            self.processes[i].send_signal(sig)

    def connect(self, i):
        return socket.create_connection((HOST, self.base + i - 1), 3)

    def call(self, i, cmd):
        with self.connect(i) as sock:
            return request(sock, cmd)

    def status(self, i):
        return dict(pair.split("=") for pair in self.call(i, "STATUS").split())

    def leader(self):
        def elected():
            states = {i: self.status(i) for i in self.processes}
            for i, s in states.items():
                if s["role"] == "leader" and all(
                    v["leader"] == str(i) and v["term"] == s["term"] for v in states.values()
                ):
                    return i
        return until(elected)

    def relinquished(self, i):
        """Without a quorum a leader steps down, then only repeats pre-votes in the same term."""
        term = self.status(i)["term"]
        until(lambda: self.status(i)["role"] == "candidate")
        assert self.call(i, "LEADER") == "0"
        for cmd in ("SET x rejected", "DEL x", "GET x"):
            assert self.call(i, cmd) == "ERR not_leader 0"
        assert self.call(i, "PING") == "PONG"
        assert self.call(i, "LOCAL b") == "VALUE 19"
        assert self.status(i)["term"] == term

    def converge(self, key, reply):
        def consistent():
            states = [self.status(i) for i in self.nodes]
            return len({s[f] for s in states for f in ("commit", "last", "applied")}) == 1 and all(
                self.call(i, "LOCAL " + key) == reply for i in self.nodes)
        until(consistent)


def linearizable(history):
    """Single-key exhaustive search. Unknown writes may complete after the timeout."""
    @functools.lru_cache(None)
    def visit(todo, value):
        if not todo:
            return True
        for i in todo:
            start, _, op, reply = history[i]
            rest = todo - {i}
            if reply is None and visit(rest, value):
                return True
            if any(history[j][3] is not None and history[j][1] < start for j in rest):
                continue
            expected, after = ("NIL" if value is None else "VALUE " + value), value
            if op.startswith("SET"):
                expected, after = "OK", op.split(" ", 2)[2]
            elif op.startswith("DEL"):
                expected, after = ("NIL" if value is None else "OK"), None
            if reply in (expected, None) and visit(rest, after):
                return True
        return False
    return visit(frozenset(range(len(history))), None)


def exercise(c):
    history = []

    def op(command, uncertain=False, barrier=None):
        if barrier:
            barrier.wait(timeout=3)
        start = time.monotonic_ns()
        answer = c.call(leader, command)
        if uncertain:
            assert answer == "ERR unknown", answer
            answer = None
        return start, time.monotonic_ns(), command, answer

    c.start()
    leader = c.leader()
    print("elected", leader, flush=True)
    cli = [c.build / "raftkv_client", HOST, str(c.base + leader - 1)]
    assert subprocess.check_output(cli + ["PING"], timeout=4) == b"PONG\n"
    assert c.call(leader, "GET x y") == "ERR command"
    with c.connect(leader) as slow:
        slow.sendall(b"\x00\x00")
        assert c.call(leader, "SET a hello world") == "OK"
        assert c.call(leader, "GET a") == "VALUE hello world"
    with c.connect(leader) as sock:
        sock.sendall(b"\xff" * 4)
        assert not sock.recv(1)
    with socket.create_connection((HOST, c.base + c.size + leader - 1), 2) as peer:
        peer.sendall(b"\0\0\0\4junk")
        assert not peer.recv(1)
    with c.connect(leader) as sock:
        for part in [b"\0", b"\0\0\4P", b"IN", b"G"]:
            sock.sendall(part)
        assert sock.recv(8, socket.MSG_WAITALL) == b"\0\0\0\4PONG"
        assert request(sock, "PING") == "PONG"
    with concurrent.futures.ThreadPoolExecutor(4) as pool:
        concurrent_op = functools.partial(op, barrier=threading.Barrier(4))
        history.extend(pool.map(concurrent_op, ["SET x A", "GET x", "SET x B", "DEL x"]))
    if c.size == 1:
        c.stop(kill=True)
        c.start()
        leader = c.leader()
        assert c.call(leader, "GET a") == "VALUE hello world"
        history.append(op("GET x"))
        assert linearizable(history), history
        return

    old = leader
    others = [i for i in c.nodes if i != old]
    assert c.call(others[0], "SET bad bad") == f"ERR not_leader {old}"
    lost = [old] + others[:c.size // 2 - 1]
    c.stop(*lost, kill=True)
    leader = c.leader()
    print("replacement", leader, flush=True)
    assert c.call(leader, "GET a") == "VALUE hello world"
    history.append(op("GET x"))
    for j in range(20):
        assert c.call(leader, f"SET b {j}") == "OK"
    assert int(c.status(leader)["base"]) > 8
    c.start(*lost)
    assert c.leader() == leader and c.status(old)["role"] == "follower"
    c.converge("b", "VALUE 19")
    assert c.call(leader, "DEL a") == "OK"
    c.stop(kill=True)
    c.start()
    leader = c.leader()
    assert c.call(leader, "GET a") == "NIL"
    assert c.call(leader, "GET b") == "VALUE 19"
    history.append(op("GET x"))

    def lose_quorum(value):
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            history.extend(pool.map(lambda cmd: op(cmd, True), [f"SET x {value}", "GET x"]))
        c.relinquished(leader)

    # Paused peers accept connections but never answer. Attempts alone are not contact.
    paused = [i for i in c.nodes if i != leader]
    c.signal(signal.SIGSTOP, *paused)
    lose_quorum("paused")
    c.signal(signal.SIGCONT, *paused)
    leader = c.leader()
    assert c.call(leader, "GET b") == "VALUE 19"
    history.append(op("GET x"))
    stopped = [i for i in c.nodes if i != leader]
    c.stop(*stopped, kill=True)
    lose_quorum("uncertain")
    # Exercise both possible outcomes of an unacknowledged write.
    isolated = leader
    if c.size == 5:
        c.stop(isolated, kill=True)
    c.start(*stopped)
    leader = c.leader()
    history.append(op("GET x"))
    if c.size == 5:
        assert history[-1][-1] != "VALUE uncertain"
        c.start(isolated)
        assert c.leader() == leader
    assert linearizable(history), history
    assert c.call(leader, "SET recovered yes") == "OK"
    for key, value in [("a", "NIL"), ("b", "VALUE 19"), ("x", history[-1][-1]),
                       ("recovered", "VALUE yes")]:
        c.converge(key, value)
    print("recovered, history consistent", flush=True)


if __name__ == "__main__":
    assert not linearizable([(1, 2, "SET x A", "OK"), (3, 4, "GET x", "NIL")])
    assert linearizable([(1, 2, "SET x A", None), (3, 4, "GET x", "VALUE A")])
    with tempfile.TemporaryDirectory() as root:
        cluster = Cluster(sys.argv[1], int(sys.argv[2]), root)
        try:
            exercise(cluster)
        finally:
            cluster.stop()
