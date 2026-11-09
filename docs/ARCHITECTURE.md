# Architecture

A Kafka-inspired distributed event log in C++17. Topics are split into
partitions; each partition is a replicated, append-only log with a leader and
followers. A 3-node Raft "ownership service" (the controller) decides which
replica leads each partition and numbers every leadership with an epoch, so a
partition never has two active leaders.

```
                        ┌──────────────── Ownership service (controller) ────────────────┐
                        │  controller-1        controller-2 (Raft leader)    controller-3 │
                        │      ▲   ◄── AppendEntries / RequestVote ──►   ▲               │
                        │  replicated state machine: brokers + broker epochs, topics,     │
                        │  partition leader / leader epoch / ISR / version,               │
                        │  consumer groups, generations, assignments, committed offsets   │
                        └──▲───────────────▲───────────────────────────────▲──────────────┘
          heartbeat + lease │    AlterIsr   │              JoinGroup / Heartbeat / CommitOffsets
          partition state ▼ │               │                              │
 ┌──────────┐  Produce(epoch) ┌─────────────┴───────────── brokers ──────┐ │  ┌───────────────┐
 │ producer │ ──────────────► │ broker-1: P0 leader e3  [0 1 2 3 4│5 6]  │ │  │ consumer group │
 │ hash(key)│                 │                          HW ┘           │◄┼──│ c1: P0, P2     │
 │ → P      │                 │ broker-2: P0 follower ─ ReplicaFetch ──► │ │  │ c2: P1         │
 └──────────┘                 │ broker-3: P0 follower ─ ReplicaFetch ──► │ └──│ (Fetch < HW)   │
                              └──────────────────────────────────────────┘    └───────────────┘
```

## Components

| Process | Code | Role |
|---|---|---|
| `elog-controller` ×3 | `src/raft/`, `src/controller/` | Raft quorum + replicated state machine; broker and consumer liveness; group coordinator |
| `elog-broker` ×N | `src/broker/`, `src/storage/` | stores partition replicas; serves Produce/Fetch; replicates as leader or follower |
| client library | `src/client/` | `Producer`, `Consumer`, `ControllerClient`, `Metadata` |
| tools | `src/tools/` | `elog-admin`, `elog-producer`, `elog-consumer` |

All traffic is gRPC (`proto/elog.proto`): services `Broker`, `Controller`, `Raft`.

## 1. Storage (`src/storage/`)

Each partition replica is a directory of **segments**. A segment is a `.log`
file of records plus a sparse `.index` file of `(offset − base, byte position)`
pairs, one every 4 KiB. Segments roll at 64 MiB and are named by their first
offset.

```
record = u32 length | u32 crc32 | i64 offset | i32 leader_epoch | i64 timestamp
         | i32 key_len | key | i32 value_len | value
```

* **Read by offset:** binary-search the segment, then the index, then scan at
  most ~4 KiB.
* **Recovery:** sealed segments trust their index (it is rebuilt if
  inconsistent). The active segment is rescanned, and the first record with a
  bad CRC, a torn length or a non-contiguous offset ends the log (the file is
  truncated there).
* **Leader-epoch cache** (`leader-epoch-checkpoint`): `(epoch, start offset)`
  pairs, used to find where a follower's log diverges from a new leader's.
* **Durability:** `--fsync=interval` (default, fsync every second, like
  Kafka: durability comes from replication) or `--fsync=each` (fsync before
  every append returns). A killed process loses nothing either way, because the
  data is in the OS page cache; only a machine crash needs replication.

Fetch responses carry records in this on-disk encoding, so a broker never
decodes what it serves. Followers validate CRC and offset contiguity before
appending.

## 2. Replication and the commit watermark (`src/broker/partition.cc`)

Replication is **pull-based**. A follower's fetcher thread sends
`ReplicaFetch(fetch_offset = its LEO, last_fetched_epoch, leader_epoch)`.

* **Leader bookkeeping.** The leader records each follower's log end offset
  (LEO) and advances the **high watermark (HW)** to the minimum LEO over itself
  and the ISR. The HW never moves backwards.
* **Commit point.** A record is *committed* once it is below the HW, i.e.
  every in-sync replica holds it.
* **What clients see.** Consumers are served only records below the HW. A
  produce request with `acks=all` returns only after the HW passes its last
  record.
* **Long polling.** A fetch with no new data waits on a condition variable, up
  to `max_wait`, for new records or an HW advance. Followers learn the new HW
  one round trip later.
* **ISR shrink and expand.** The leader asks the controller (`AlterIsr`) to
  remove followers that have not caught up within `replica_lag_ms` (3 s), and
  to re-add followers whose LEO reached the HW in the current epoch.
* **Pending additions.** While an expansion is pending, the new member already
  counts in the HW computation (Kafka's "maximal ISR"). So the HW can never
  pass a replica the controller may already consider in sync.
* **`min.insync.replicas`.** An `acks=all` produce is refused with
  `NOT_ENOUGH_REPLICAS` while the ISR is smaller than this (default 2 for
  RF=3).

**Divergence and truncation (KIP-101/279 style).** A new leader may lack
records that the old leader appended but never committed. The follower sends
the epoch of its last record. The leader answers with the end offset of that
epoch in *its* log. If the follower's log goes further, the leader replies
`diverging`, and the follower truncates to
`min(leader's end offset, its own end offset for that epoch)`, then refetches.
Committed records are never truncated: they are below the HW and so on every
in-sync replica, and the new leader was one of them.

## 3. Ownership service (`src/raft/`, `src/controller/`)

**Raft** (`raft.cc`) is a from-scratch implementation:

* leader election with randomized timeouts (400–800 ms) and log replication;
* the commit rule of §5.4.2 (a new leader commits a no-op in its own term);
* durable `term`/`votedFor` and a CRC-framed log, fsynced before replying;
* fast log back-off via `conflict_index`.

Snapshots and membership changes are out of scope.

**Replicated state machine** (`state.cc`). Every change is a `pb::Command` in
the Raft log, applied deterministically on all 3 nodes:

| Command | Effect |
|---|---|
| `RegisterBroker` | new broker epoch (= Raft index); a restart of a live broker is treated as a failure first; offline partitions whose last ISR member returns get it as leader |
| `BrokerDown` | broker fenced; partitions it led get the first live ISR member (replica order) as leader with **leader epoch + 1**; it leaves every ISR. If it was the only ISR member, the partition goes offline (no unclean election) |
| `CreateTopic` | replicas placed round-robin over live brokers, leaders spread |
| `AlterIsr` | accepted only from the current leader with the current broker epoch, leader epoch **and** partition version; never adds a fenced broker |
| `ElectPreferred` | moves leadership back to the partition's preferred (first-listed) replica, **leader epoch + 1**; accepted only if the partition version is unchanged and that replica is alive and in the ISR |
| `JoinGroup`, `RemoveMembers`, `CommitOffsets` | consumer-group protocol (§5) |

**Liveness** is soft state on the Raft leader only:

* It records the last heartbeat per broker and per group member.
* When a session expires, it *proposes* `BrokerDown` / `RemoveMembers`, and
  the decision itself goes through Raft.
* A newly elected controller restarts every session timer, so a controller
  failover never expels anyone.
* It also tracks partitions whose preferred replica is alive and in sync but
  not the leader. After `--leader-rebalance-ms` (default 10 s) in that state it
  proposes `ElectPreferred`. Without this, the first broker back after a
  failure or a full restart would keep every leadership it picked up.

Followers answer `NOT_CONTROLLER` with a leader hint, which
`ControllerClient` follows.

## 4. No two active owners: epochs + leases

1. **Leader epoch.** Every leadership change increments the partition's leader
   epoch in the Raft log. Every Produce, Fetch and ReplicaFetch request carries
   the sender's view of the epoch, and the broker rejects older epochs
   (`FENCED_LEADER_EPOCH`).
   * A deposed leader cannot get followers to replicate from it: they fetch
     with the newer epoch and from the new leader.
   * It cannot shrink the ISR either: `AlterIsr` with its old epoch is
     rejected.
   * So it can never advance its HW, and an `acks=all` write it accepts is
     never acknowledged.
2. **Broker lease.** A broker acts as leader only while its last successful
   heartbeat was *sent* less than `session_ms` ago. The controller declares it
   dead only `session_ms` after it *received* that heartbeat, so a frozen or
   partitioned leader stops serving before the new leader is elected. This
   also covers `acks=1` writes and reads.
3. **Broker epoch.** A paused broker that wakes up after being declared dead
   gets `STALE_BROKER_EPOCH` on its next heartbeat. It then re-registers as a
   new incarnation and comes back as a follower everywhere. Demo 1 in
   `--mode=pause` shows this.

## 5. Producers and consumer groups (`src/client/`)

**Producer**

* Picks the partition as FNV-1a(key) mod P, or round-robin when there is no
  key.
* Batches per partition, up to `batch` records or `linger_ms`.
* Keeps at most one request in flight per partition, so retries never reorder
  records within a partition.
* On leadership or epoch errors it refreshes metadata and retries until
  `delivery_timeout`. A retry after a lost ack can duplicate records, which
  makes delivery **at-least-once**.

**Consumer groups** use an eager rebalance protocol coordinated by the
controller:

1. A membership change (join, leave, session expiry, subscription change)
   moves the group to *Rebalancing*. Heartbeats answer
   `REBALANCE_IN_PROGRESS`.
2. Each member commits what it has processed, drops its partitions and calls
   `JoinGroup` again.
3. When every member has rejoined, or stragglers are expelled after the
   session or rebalance timeout, the **generation** increments. Partitions are
   then assigned round-robin over the sorted member ids, deterministically on
   every controller node.
4. Nobody owns anything between steps 1 and 3, so each partition has
   **exactly one owner** per generation.
5. `CommitOffsets` must carry the current generation and only cover partitions
   the member owns. A zombie from an old generation is rejected.
6. Committed offsets live in the Raft state machine, so they are durable and
   replicated 3×.

`poll()` first commits the offsets of the records returned by the *previous*
`poll()`, which the application has processed by then. It returns at most
`max_poll_records` (500) records. A crash re-delivers at most what was
processed since the last commit.

## 6. Failure handling

| Failure | Detection | Reaction |
|---|---|---|
| partition leader crashes | broker session (2 s) expires on the controller | `BrokerDown`: new leader from the ISR, epoch + 1; producers/consumers get `NOT_LEADER`, refresh metadata and retry |
| leader frozen (GC pause, SIGSTOP) | same | its lease has already expired, so it serves nothing. On waking: `STALE_BROKER_EPOCH`, re-register, follower, truncate |
| follower crashes | session expiry (controller) or lag (leader) | removed from ISR; HW keeps moving with the remaining ISR (≥ min ISR) |
| broker restarts | `RegisterBroker` | follower everywhere; catches up; leader re-adds it to the ISR; 10 s later `ElectPreferred` gives back the leaderships it is preferred for |
| whole cluster restarts | — | Raft log replayed on every controller; brokers recover their logs (CRC scan, index rebuild) and HW checkpoints, re-register, catch up; committed offsets come back with the Raft state |
| all ISR members down | — | partition offline until an ISR member returns (no data loss by election) |
| controller node crashes | Raft election timeout | survivors elect a leader (≈0.4 s); broker leases (2 s) outlast the election |
| consumer crashes | group session (6 s) | rebalance; partitions resume from committed offsets |
| torn write / bad CRC on disk | recovery scan | log truncated at the first bad record; replicas refill it |

## 7. Guarantees

* **At-least-once delivery.** An acknowledged record is never lost while one
  in-sync replica holding it survives. Producer retries and consumer restarts
  can deliver a record more than once.
* **Ordering.** Records are totally ordered within a partition, and therefore
  per key (one key maps to one partition). There is no order across
  partitions.
* **Durability of acknowledged writes (`acks=all`).** Such a write is on every
  ISR member, at least `min.insync.replicas` of them, before the producer is
  told.
* **One owner.** When a leader fails, its lease has expired before the
  controller replaces it, so two brokers never act as leader at once. When
  leadership is *moved* to a healthy preferred replica, the old leader may
  keep accepting writes until its next heartbeat (≤ 200 ms). It still cannot
  commit anything the new leader lacks: the new leader is in the ISR it
  waits for. Those writes time out or get `NOT_LEADER` and are retried, and
  the old leader truncates them when it becomes a follower. At most one
  consumer owns a partition per generation.
* **Ownership service.** It tolerates 1 failed node out of 3 (Raft majority).

## 8. Limitations / non-goals

* No retention or compaction: logs grow forever. No Raft snapshots: controller
  restart replays the whole Raft log.
* No idempotent or transactional producer, so there is no exactly-once.
* Controller metadata is read from the Raft leader's applied state without a
  ReadIndex round. A partitioned ex-leader could serve slightly stale metadata
  for one election timeout. Clients tolerate this because brokers check
  epochs.
* No authentication or TLS. All measurements are on one machine (loopback
  network, shared disk).
