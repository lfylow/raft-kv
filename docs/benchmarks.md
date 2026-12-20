# Loopback benchmark

```sh
cmake -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_COMPILER=g++
cmake --build build
python3 -B tests/bench.py build 500
```

Run from the filesystem you want to measure. The driver owns the child processes and temporary directories. It uses a persistent connection per worker and one outstanding request per connection. Each row makes 500 requests against one key. Values contain 128 bytes. Mixed traffic alternates equal numbers of SET and GET operations across four workers. GET uses the same durable replication path as writes.

## One measured run

Arch Linux x86-64, Linux 6.18.67 LTS, AMD Ryzen 5 5600 (6 cores, 12 threads), 16,288,520 KiB RAM, Btrfs, GCC 16.2.1 Release. All processes ran on one host. The WAL used `fdatasync`, directory updates used `fsync` and the snapshot interval was 256. No relaxed durability mode was used.

| Nodes | Workload | Clients | Seconds | Ops/s | p50 ms | p95 ms | p99 ms | Peak KiB | WAL bytes before → after |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | SET | 1 | 0.623 | 802 | 1.174 | 1.468 | 2.833 | 4424 | 19906 → 71917 |
| 1 | GET | 1 | 0.623 | 803 | 1.187 | 1.452 | 2.417 | 4424 | 71917 → 39316 |
| 3 | SET | 1 | 1.894 | 264 | 3.667 | 4.255 | 5.018 | 4336 | 852 → 171165 |
| 3 | GET | 1 | 1.865 | 268 | 3.656 | 4.199 | 4.987 | 4336 | 171165 → 72642 |
| 3 | SET | 4 | 0.947 | 528 | 7.308 | 8.808 | 9.909 | 4336 | 72642 → 133905 |
| 3 | Mixed | 4 | 0.944 | 530 | 7.425 | 8.486 | 10.080 | 4336 | 133905 → 86385 |

All six rows recorded zero errors and zero unknown outcomes. Percentiles use nearest ranks on client round trips. Throughput includes worker startup. Peak RSS is the highest per-process Linux VmHWM seen among the active nodes, cumulative since process start. File sizes sum the current WAL files across the cluster. Compaction explains negative deltas. Rows for each size share state.

| Event | Observed ms | Measurement boundary |
| --- | ---: | --- |
| WAL restart | 3.74 | Start to verified LOCAL, 121 entries, 25,634 bytes |
| Snapshot restart | 3.72 | Start to verified LOCAL, base 256, 19,830 bytes |
| Leader failover | 1151.15 | SIGKILL through agreement on a new leader and a successful consistent GET |
| Follower catch-up | 103.88 | Restart after 300 missed writes through equal indices and verified local values |

Restart measurements include process and socket setup and exclude election time. Recovery uses a 1 ms polling delay, election and catch-up checks 25 ms. Each event was sampled once per run. Election retries can dominate failover time. The two recovery images contain different workloads. These short runs characterize this host and configuration only.
