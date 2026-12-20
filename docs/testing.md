# Testing

Run these commands after the [Release build](../README.md). CTest discovers 27 GoogleTests and three process tests. The default suite needs no external services.

```sh
ctest --test-dir build -LE integration --output-on-failure
ctest --test-dir build -L integration --repeat until-fail:5 --output-on-failure
RAFT_SEEDS=5000 build/raftkv_tests --gtest_filter=Simulation.UnreliableNetwork
```

## What the tests exercise

| Layer | Checks |
| --- | --- |
| Store and protocol | Concurrent access, capacity, snapshot round trip, frame length, CRC, command syntax, membership and message type |
| Core | Repeated split votes, stale votes and acknowledgements, prefix checks on heartbeats, current-term commitment, ordered replies, read isolation and compaction |
| Simulation | Seeds 1–100 partition a leader and heal the cluster. Seeds 101–140 inject loss, delay, duplication and reordering. The seed appears in GoogleTest failures. |
| Storage | One-byte system calls, read and sync errors, disk full, torn final header or body, interior corruption, conflicting suffixes, vote recovery and exclusive directory ownership |
| Processes | Separate temporary directories, real CLI and sockets, slow and fragmented requests, SIGKILL, failover, snapshot catch-up, full restart, quorum loss and convergence |

The linker wraps selected POSIX calls in the test executable only. One test exits a child process on either side of checkpoint rename. Another fails synchronization before a conflicting tail can replace the original. These cover the file replacement protocol. They cannot reproduce a physical device losing acknowledged writes.

The simulator runs the actual core with controlled logical ticks. It tracks leaders per term and checks retained committed commands against previous observations. A regression found with seed 115 drops a response after a follower compacts farther than its leader. The named test `Snapshot.LostAckAfterFollowerCompaction` reproduces it without randomness.

### Concurrent histories

[The TCP harness](../tests/cluster.py) records monotonic invocation and response times on one initially absent key. Four clients race two writes, one read and a delete. Later reads span leader replacement and restart. During quorum loss a write and read have unknown outcomes. The five-node test also removes the isolated leader before restoring a quorum.

A memoized search enumerates possible sequential executions. A completed operation must precede every operation invoked after its response. An unknown operation may be absent or take effect after its invocation, even after its timeout. Each observed result must agree with the sequential key-value model. This checks a bounded sample of single-key histories. It cannot prove linearizability for all executions.

## Tooling

```sh
for san in address,undefined thread
do
  cmake -B "build-$san" -G Ninja -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE=Debug \
    -DCMAKE_CXX_FLAGS="-fsanitize=$san -fno-omit-frame-pointer"
  cmake --build "build-$san"
  ASAN_OPTIONS=detect_leaks=1 UBSAN_OPTIONS=halt_on_error=1 \
    ctest --test-dir "build-$san" --output-on-failure
done

cmake -B build-analysis -G Ninja -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_EXPORT_COMPILE_COMMANDS=ON
find src include tests -name '*.cpp' -o -name '*.hpp' | xargs clang-format --dry-run --Werror
clang-tidy -p build-analysis src/*.cpp src/*/*.cpp

cmake -B build-coverage -G Ninja -DCMAKE_CXX_COMPILER=g++ \
  -DCMAKE_CXX_FLAGS="--coverage -fprofile-update=atomic"
cmake --build build-coverage
ctest --test-dir build-coverage --output-on-failure
find build-coverage/CMakeFiles -path '*/src/*.gcno' | xargs gcov -n
```

Local clean builds on Arch Linux x86-64 passed 30/30 under GCC 16.2.1 and Clang 23.1.5, both Debug and Release. Separate Clang address/undefined and thread sanitizer builds passed the same suite with leak checking enabled on the address build. SIGKILL prevents exit-time leak reports for the killed processes. Five consecutive Release runs of each TCP test and 5,000 unreliable delivery seeds passed. GCC coverage counted 708 of 760 executable lines across the seven implementation files under `src/`. Headers and tests are excluded.
