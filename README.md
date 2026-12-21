# raft-kv

A C++17 key-value store with a hand-written Raft implementation. Run one, three or five Linux processes on loopback. Each has a TCP client port, a separate peer port and its own durable log. A three-node cluster can lose one process, a five-node cluster two.

`SET`, `DEL` and **`GET`** all go through the log. This makes an isolated leader unable to serve a successful consistent read. `LOCAL` reads the last applied state on any node and can be stale.

Elections use Pre-Vote and CheckQuorum. An isolated member cannot raise its term and does not depose a healthy leader when it returns. A leader that loses contact with a majority steps down after about 700 ms.

## Build and run

Use CMake 3.20+, a C++17 compiler and Linux. Tests require GoogleTest and Python 3.9+. On Arch the packages are `cmake gcc gtest python` plus a build tool such as `ninja`. For just the server and CLI, configure with `-DBUILD_TESTING=OFF`.

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build --output-on-failure
python3 tests/run.py build 3
```

The foreground supervisor prints the elected leader's port. Ctrl-C stops its children and preserves `data-3-nodes/`. Repeat the command to recover. Use `1` or `5` for other cluster sizes.

In another terminal, ask any available member for the leader ID. If the answer is zero, wait for the election to finish.

```sh
client=./build/raftkv_client
$client 127.0.0.1 5000 STATUS
id=$($client 127.0.0.1 5000 LEADER)
port=$((4999 + id))
$client 127.0.0.1 "$port" SET greeting "hello world"  # OK
$client 127.0.0.1 "$port" GET greeting                # VALUE hello world
$client 127.0.0.1 "$port" DEL greeting                # OK
$client 127.0.0.1 "$port" GET greeting                # NIL
```

### See a leader fail

```sh
python3 tests/cluster.py build 3
```

This starts a separate, temporary cluster, confirms a write, kills the leader with SIGKILL and reads from its successor. It brings the former leader back behind the snapshot boundary, checks convergence, restarts the entire cluster and tests loss of quorum with paused and killed peers. The five-node variant also forces a conflicting uncommitted suffix.

### Manual configuration

```text
raftkv_server [base-port [size id data-dir [snapshot-interval]]]
```

The default is a single node on port 5000 with storage in `data-5000/`. All members must agree on base port and size. IDs run from 1 to size. Member **i** listens on **base + i − 1** for clients and **base + size + i − 1** for peers. Use a dedicated, persistent directory per member with an existing parent. The WAL binds the directory to that configuration. The snapshot interval defaults to 256 applied entries and accepts 1 through 512.

### Docker Compose on Linux

```sh
docker compose up --build -d
docker compose exec one raftkv_client 127.0.0.1 15500 STATUS
docker compose down
```

The three containers use host networking with loopback-only listeners on ports 15500–15505. Named volumes survive `down`. Reserve those ports and use a unique Compose project name when running alongside other projects.

## Design

```mermaid
flowchart LR
    Client -->|framed commands| Poll[Nonblocking poll loop]
    Peers <-->|Raft RPC| Poll
    Poll -->|ticks and messages| Node[Raft core]
    Node -->|committed entries| KV[KV state machine]
    Node -->|term, vote, log, commit| WAL[WAL and snapshot]
    WAL -->|sync complete| Poll
    Poll -->|applied result| Client
```

One event loop owns each node. The same [Raft core](src/raft.cpp) runs under an artificial clock in the simulator. The runtime persists each change before releasing votes, replication responses or client results. Snapshots replace a committed prefix and keep any required suffix.

* [Consensus, protocol and recovery](docs/design.md)
* [Fault tests and history checking](docs/testing.md)
* [Reproducible benchmarks](docs/benchmarks.md)

## Scope and evidence

This is a local systems project. It assumes trusted peers, fixed membership and disks that honor synchronization. There is no TLS, authentication, automatic client deduplication or protection against simultaneous disk loss. All processes share a machine and its failure domain. The serialized keyspace is limited to 2 MiB. Synchronous disk I/O can delay a node.

A local run covered 39 GoogleTests and three TCP scenarios. A single client on a three-process cluster measured 264 writes/s and 268 consistent reads/s with 128-byte values and durable sync. See the linked methodology for hardware, distributions and test limits.

[MIT license](LICENSE)
