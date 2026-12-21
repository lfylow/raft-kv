# Consensus, protocol and recovery

## Consensus

[Raft Figure 2](https://raft.github.io/raft.pdf#page=4) is the reference for elections and log replication. The core consumes logical ticks and messages. The server supplies a monotonic clock, serializes input and drains outputs after each transition. A heartbeat interval is seven 10 ms ticks. Election timeouts are uniformly sampled from 35–70 ticks. Pre-Vote and CheckQuorum follow sections 9.6 and 6.2 of [Ongaro's dissertation](https://github.com/ongardie/dissertation).

* A real election increments the term and records a self-vote. Each configured member counts once. Vote requests compare the last term first, then the last index. Granting a vote resets the election timer. Stale traffic and refused votes cannot indefinitely postpone an election.
* A higher term clears the vote and forces a step-down. A candidate also follows a valid leader in the same term and retains its vote. The leader appends a no-op on election.
* Every append, including a heartbeat, checks the preceding index and term. Only a conflicting entry can truncate an existing suffix. A follower advances commitment at most to the last index covered by this request. A mismatch inside the committed prefix fails closed.
* A leader counts itself and distinct follower matches. Only a majority for an entry in the current term can advance commitment by counting replicas. Earlier entries commit with it. Old terms are ignored, matches never decrease during a leadership term and rejection applies only to the current probe.
* If an acknowledgement is lost after follower compaction, the leader may probe a discarded index. The rejection reports the snapshot boundary. The leader retries there and checks the term before crediting any progress. A follower behind the leader's retained log receives a full snapshot.

## Elections

```mermaid
stateDiagram-v2
    [*] --> Follower
    Follower --> PreCandidate: election timeout
    PreCandidate --> PreCandidate: timeout, new round
    PreCandidate --> Candidate: majority of pre-votes / term + 1, vote for self
    Candidate --> PreCandidate: timeout
    Candidate --> Leader: majority of votes
    Leader --> Follower: no quorum contact for 70 ticks
    PreCandidate --> Follower: leader, granted vote or higher term
    Candidate --> Follower: leader or higher term
    Leader --> Follower: higher term
```

**Pre-Vote.** A node first asks whether it could win the next term. The request carries that prospective term. The receiver neither adopts it nor records a vote, and its election timer keeps running. It agrees if the prospective term is above its own, the log is fresh enough and it has not heard from a leader for 35 ticks, the shortest election timeout. A leader refuses. Only a majority starts the real election, so an isolated node repeats the question without changing its term.

Every reply carries its sender's actual term. The rule for higher terms therefore applies to all messages except the pre-vote request. Agreement counts once per member and only for the round that asked. A leader's append, a granted real vote or a higher term ends the round.

**CheckQuorum.** Requests are stamped with the sender's tick and a reply returns the stamp. For each peer the leader keeps the newest stamp answered in its current term. Rejections count, outgoing messages do not. On every tick it counts itself and the peers whose stamp is less than 70 ticks old, and steps down without a majority. Crediting the time of the request means that a delayed or repeated reply cannot extend leadership. The leader therefore steps down within 70 ticks of sending the last request a quorum answered. A new leader starts with one full window for every member.

Stepping down keeps the term, vote, log and commit index and clears the leader hint. Pre-vote rounds and contact stamps are volatile and never reach the WAL. A restarted node starts as a follower with a random tick origin, so a reply from before the restart is very unlikely to match a new round. Over TCP it cannot arrive at all, since its connection died with the process.

Some disruption remains possible:

* A member that already holds a higher term, for example after losing a real election, still forces one new election when it returns.
* A member that restarted within the last heartbeat does not remember the leader and can agree to a pre-vote.
* Ticks missed during a stall are not replayed. A stalled event loop stretches both windows in real time.
* A quorum member that regularly needs more than 700 ms to answer, for example on a very slow disk, makes leadership unstable.

CheckQuorum is not a read lease. During the window an isolated leader may coexist with its successor, which is why `GET` stays in the log.

## One operation

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Leader
    participant F as Follower
    C->>L: SET, DEL or GET
    L->>L: Append and sync local record
    L->>F: AppendEntries with prefix check
    F->>F: Persist log and known commit boundary
    F-->>L: Ack through last matched index
    L->>L: On majority, apply in order and sync commit
    L-->>C: Result for this term and index
    L->>F: Propagate commit on next append or heartbeat
```

The client result is captured during application, even when a batch contains several operations on one key. A pending socket carries the exact term and index. Leadership loss, including a lost quorum, or a 1.5 s wait returns `ERR unknown`. A disconnect can leave the same ambiguity. A retry is a new operation and can interleave with other clients. For example, a second `DEL` can return `NIL` after the first succeeded.

A logged `GET` observes the state at its position in that order. This costs a replicated record and disk synchronization. A node isolated from a quorum can report itself as leader until the CheckQuorum window closes and can always serve `LOCAL`. Neither response establishes current leadership.

## TCP

Both ports use a four-byte unsigned big-endian payload length. The client stream supports multiple sequential requests. A request is at most 8,192 bytes. Commands are uppercase, separated by ASCII spaces and contain no tab, CR, LF or NUL. Keys are nonempty and contain no spaces. The value is everything after the key separator, including additional spaces.

| Request | Reply |
| --- | --- |
| `SET key value` | `OK` or `ERR full` if the replicated capacity check fails |
| `DEL key` | `OK` or `NIL` |
| `GET key`, `LOCAL key` | `VALUE value` or `NIL` |
| `PING`, `LEADER` | `PONG` or a numeric leader hint, zero if unknown |
| `STATUS` | ID, role, leader, term, commit, applied, last index, snapshot base and leader match indices in ID order |

`STATUS` reports `candidate` in both election phases. `ERR not_leader N` points to a possible leader. N is zero during an election and after a quorum loss. `ERR busy` means the uncommitted window reached 128 entries. Neither response proposes the command. Invalid commands return `ERR command`. Invalid frame lengths close the socket. CLI exit codes are 0 for normal replies, 2 for server errors and 1 for local or transport errors.

Each peer connection carries one request and one reply. The receiver checks the configured cluster, endpoints by ID, type, term, lengths and CRC. The caller also checks the response against the expected peer, request kind and index. A dropped connection is retried by subsequent Raft traffic. There is at most one outbound RPC per peer, 16 inbound peer connections and 128 client connections per node. Nonblocking I/O and deadlines bound socket work.

The peer payload starts with `RKV1`. All inner integers are unsigned big-endian 64-bit values. Fields in order are base port, size, kind, sender, recipient, term, index, preceding term, commit or rejection hint, counted entries, snapshot bytes and CRC-32 of the preceding payload. Kinds 0–8 are vote, grant, denial, append, acknowledgement, rejection, install, pre-vote and pre-vote grant. Denial answers both kinds of vote. A pre-vote grant is the only message that may carry term zero. A byte string carries its length first. An entry contains a term and command string. Batches hold at most 16 entries. The maximum peer frame payload is 2 MiB plus 256 bytes. CRC detects accidental damage. Local processes able to forge peer traffic are outside the fault model.

The stamp is not a wire field. A connection carries one request and one reply, so the caller attaches the stamp of the request it sent. The frame layout and the WAL format are the same as before Pre-Vote. An older binary closes the connection on kinds 7 and 8, which leaves pre-votes unanswered. Upgrade by restarting all members on the new version. Running mixed versions is not supported.

## Durable state

The server takes an exclusive nonblocking directory lock. `raft.wal` starts with a checkpoint followed by deltas. A record has magic `WAL1`, body length, its bitwise complement, CRC-32 of the body and the body. The three header numbers use the same 64-bit encoding as peer fields. A body is limited to 8 MiB.

1. The checkpoint starts with base port, size, node ID, last included index and term, then a length-prefixed snapshot of alternating key and value strings.
2. Every record stores current term, vote (zero for none), commit index and a counted list of entries. The checkpoint includes the retained suffix. Deltas contain only newly appended entries. The previous last index and term witness whether the prefix still matches.
3. Appends use complete-write loops and `fdatasync`. A conflict, new snapshot or 1,024 records triggers replacement. The node writes and syncs `raft.wal.next`, renames it over the old WAL, then syncs the directory. The old file remains authoritative until rename. A leftover temporary file is ignored. The parent of the data directory is also synced.
4. Startup checks the checkpoint, checksums, bounds and monotonic metadata. Only an incomplete trailing delta is truncated. Complete corrupt records, an incomplete checkpoint or failed I/O stop the process. Recovery restores the snapshot, then replays through the recorded commit boundary. The remaining suffix participates in Raft without appearing in local reads.

Snapshot creation uses the applied index and its term. An incoming snapshot advances only beyond the local commit boundary. A matching boundary retains the suffix. Otherwise the follower discards its uncommitted tail. The same checkpoint replacement persists both cases before any acknowledgement. One synced file avoids cross-file ordering between a snapshot and the log.

Do not remove, roll back or copy a member's directory to another member. A missing WAL is treated as first boot. The model covers process crashes and interrupted appends. File deletion, arbitrary disk rollback and Byzantine peers require protections beyond this implementation.
