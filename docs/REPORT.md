# Kafka-Inspired Distributed Event Log — Project Report (draft)

**Team:** Rajai Tarun Kanaiyalal (2025201034), Shubham Kumar Sunny (2025201025) · **Problem statement:** No. 28 · **Language:** C++17

> Draft from the local (single-machine) runs. The numbers in §5 should be re-measured on separate RCE
> machines before submission; see §7.

## 1. Problem

The task is to build an event log in the style of Apache Kafka:

* brokers store topics as partitioned, append-only logs with offsets;
* producers route records by key;
* every partition has a leader and replicated followers, and a commit
  watermark limits what consumers can read;
* consumer groups share partitions and keep durable committed offsets;
* a small consensus-backed ownership service replaces a failed leader without
  ever having two active owners.

The system must survive leader failure, consumer restarts and rebalancing
without losing committed records. We report throughput and recovery time, and
state the delivery and ordering guarantees.

## 2. Design

Full design: [ARCHITECTURE.md](ARCHITECTURE.md). Diagram: [architecture.html](architecture.html).

| Concern | Mechanism |
|---|---|
| Partitioning | `FNV-1a(key) mod P`; one producer sender thread per partition with one request in flight, so retries keep order |
| Storage | segments (64 MiB) of CRC-32-framed records + sparse offset index (4 KiB); torn or corrupt tail truncated on recovery |
| Replication | followers pull with `ReplicaFetch` (long-poll); leader tracks follower LEOs; **HW = min LEO over the ISR**; consumers read only below the HW; `acks=all` returns once the HW passes the batch |
| ISR | leader shrinks lagging followers / re-adds caught-up ones through the controller (`AlterIsr`, checked against leader epoch + partition version); pending additions count toward the HW; `min.insync.replicas` enforced |
| Leader election | 3-node Raft controller (own implementation, with **Pre-Vote** so a rejoining node cannot depose a healthy leader). On broker session expiry it commits `BrokerDown`: the first live ISR member becomes leader with **epoch + 1**. No unclean election |
| Controller log | **snapshots + log compaction**: every 1,000 applied entries the state machine is snapshotted and the log before it dropped; a follower that needs dropped entries receives `InstallSnapshot` |
| Idempotent producer | producer id from Raft (`InitProducerId`); records carry `(producer id, sequence)`; each replica derives per-producer dedup state from its log, so even a *new* leader answers a retried batch with the original offsets instead of appending a copy (partly replicated batches: only the missing records are appended) |
| Leader balance | once a partition's preferred (first-listed) replica has been alive and in the ISR for 10 s, the controller commits `ElectPreferred` to give it back the leadership (epoch + 1). Without it, the first broker back after a failure or full restart would lead everything |
| Fencing | (1) every Produce/Fetch/ReplicaFetch carries the leader epoch, stale ones are rejected; (2) broker lease: a leader stops serving before the controller may replace it; (3) broker epoch: a zombie must re-register as a new incarnation |
| Divergence | follower sends the epoch of its last record; leader answers with that epoch's end offset in its log; follower truncates the uncommitted tail (Kafka KIP-101/279) |
| Consumer groups | eager rebalance coordinated by the controller; generation bumps when every member has rejoined; commits are fenced by generation and ownership; offsets stored in the Raft state machine |

## 3. Implementation

About 10,600 lines, all C++ apart from the protocol definition: system 6,100, test harness 2,800, unit tests
1,200, proto 530.

| Module | Contents |
|---|---|
| `src/storage` | log segments, index, recovery, leader-epoch cache, producer (dedup) state |
| `src/raft` | Raft node (election with Pre-Vote, replication, commit, apply, snapshots / InstallSnapshot) + durable log, meta and snapshot |
| `src/controller` | replicated state machine (brokers, topics, partitions, groups, offsets), gRPC service, liveness |
| `src/broker` | partition replica (HW, ISR, fencing, divergence), broker service, fetcher threads |
| `src/client` | producer, group consumer, controller client, metadata cache |
| `src/tools` | `elog-admin`, `elog-producer`, `elog-consumer` |
| `src/harness` | `elog-cluster` (launcher), `elog-demo` (fault injection), `elog-check` (checker), `elog-bench` (benchmarks + SVG plots) |

**Testing.** There are 28 GoogleTest cases:

* storage: CRC vector, record round trip (including producer fields), segment
  roll, index recovery, torn tail, corrupt record, truncation, follower append
  validation, dedup rules (duplicate / partial / out-of-order / gaps), producer
  state surviving restart (with and without snapshot), truncation and
  replication;
* controller state machine: placement, failover epoch bump, no unclean
  election, restart fencing, AlterIsr validation, preferred-leader election
  (only once in sync, never on a stale version), rebalance exclusivity and
  generation fencing, determinism across replicas, snapshot → restore →
  identical continuation;
* Raft: single leader, replication, leader loss, restart catch-up, no progress
  without a majority, compaction + a follower caught up by `InstallSnapshot` +
  restart from snapshot, and a rejoining node that must not disturb the leader
  (fails 3/3 with Pre-Vote disabled);
* in-process cluster: produce across a leader kill with every acknowledged
  record checked at its offset and no duplicates, a retried batch answered with
  its original offsets by the *new* leader after failover, and group rebalance
  + resume.

The new Raft and idempotence tests passed 20 repeated runs and the full suite
passes repeatedly. Besides Apple clang, the code
builds without warnings with GCC 13 on Ubuntu 24.04 (Docker image and CI,
using Ubuntu's packaged gRPC) and passes a GCC 15 syntax check.

**Checker** (`src/harness/check.cc`, also `elog-check`). For every run it verifies:

* every acknowledged record is in the log at exactly the acknowledged
  (partition, offset);
* for every (producer, key), first occurrences are in send order (records
  carry their producer id, so several producers can share a topic);
* every acknowledged record was consumed;
* there are no offset gaps;
* no partition has two owners in the same generation.

## 4. Demonstrations

All runs used 3 controllers + 3 brokers as local processes, with acks=all,
RF=3 and min ISR 2.

| Demo | Fault | Outcome | Checker |
|---|---|---|---|
| Leader failure (kill) | SIGKILL leader of `orders-0` at 5k rec/s | broker 2 elected at epoch 1. Produce with the old epoch → `FENCED_LEADER_EPOCH`. Restarted broker rejoined as follower, was re-added to the ISR and later got its leadership back (preferred replica). Recovery 1.98 s = detection 1878 + election 14 + catch-up 90 ms | 75,001 acked = 75,001 in the log; 0 missing, 0 wrong offset, 0 order violations, 0 duplicates, 0 lost |
| Leader failure (pause) | SIGSTOP the leader for 5 s, then SIGCONT | lease expired while frozen. On waking: `broker_fenced` → re-register → `became_follower was_leader=1`. Recovery 2.56 s | 75,001 acked = 75,001 in the log; 0 lost |
| Consumer restart | SIGKILL consumer mid-stream, restart | each partition resumed **exactly** at its committed offset (7488 / 6234 / 9486). 3,084 records re-delivered (processed after the last commit), 0 skipped. First record 4.75 s after restart (old member's session had to expire) | 60,000 acked, 0 lost, 0 gaps |
| Rebalancing | c1 → +c2 → +c3 → c2 leaves → c3 crashes | 5 generations. Rebalance completion 98 / 707 ms on join, 125 ms on leave, 520 ms after session expiry (crash detected 3.4 s after kill: 4 s after its last heartbeat). Each partition had exactly one owner per generation | 90,001 acked, 0 lost, 0 gaps, 0 ownership conflicts, 1,275 re-delivered |
| Controller failover | SIGKILL Raft leader; controllers snapshot every 20 entries | new controller in 526 ms; 0 broker leases lost; ≈2,500 acks in every 500 ms window through the election. The restarted node caught up via `InstallSnapshot` (the leader had compacted past it), and thanks to Pre-Vote the term and leader did not change | 70,001 acked = 70,001 in the log, 0 lost |
| Full cluster restart | SIGKILL all 3 controllers + all 3 brokers at once, restart them | brokers registered 0.53 s and every partition fully in sync 1.39 s after the restart. All 50,000 pre-crash records readable at the same offsets; committed offsets unchanged (8816 / 8515 / 8513) and the consumer resumed exactly there. The first broker back led every partition; 11.1–11.4 s after the restart two leaderships moved back to their preferred replicas while 5k rec/s of new writes ran (0 failed) | 125,001 acked (2 producers) = 125,001 in the log, 0 lost, 0 gaps, 2,343 re-delivered |

In all six runs the log holds exactly as many records as were acknowledged:
idempotent retries left no duplicates, across leader failures, ISR changes and
a full restart. Before idempotence, the leader-kill run left 8 duplicate records.

The cluster also runs under Docker Compose (`docker/`): a killed leader
container is replaced at epoch 1, writes continue, and the restarted container
rejoins the ISR.

The demos and tests found and fixed six real problems:

1. **Controller registration race.** A re-registered broker could be declared
   dead immediately because its liveness timestamp was stale.
2. **Producer hung on a frozen leader.** A request to a SIGSTOPped leader
   waited for the whole RPC deadline (6 s → 2 s).
3. **Unbounded re-delivery after a crash.** Without `max_poll_records`
   (500), 13k records were re-delivered after a crash; with it, 1.6k.
4. **Leadership piled onto one broker.** The full-restart demo showed every
   partition led by whichever broker re-registered first, for good. This led
   to preferred-leader election (§2).
5. **Partly replicated batch on a new leader.** Replication is byte-limited,
   so a follower can hold only the first records of a batch when the leader
   dies. The first dedup version rejected the retry as out of order (a unit
   test caught this); the leader now appends only the missing records.
6. **A restarting controller deposed a healthy leader.** It timed out before
   the leader's heartbeats reached it and started elections with a higher term
   (seen in the controller-failover demo: term 2 → 4, leader changed). Fixed
   with Raft Pre-Vote.

## 5. Performance

Setup: a single 8-core laptop (8 GB) running all processes. Loopback network, shared
SSD. 100-byte values, 1,000 keys, one idempotent producer process, median of 3 runs;
each configuration runs on a fresh cluster.

![throughput](../results/bench/throughput.svg)

| Sweep | Result |
|---|---|
| Partitions (RF=3, acks=all, batch 500) | 1 → 492k rec/s; 2 → 664k; 3 → 692k; 6 → 746k; 12 → 713k. Saturates near 0.7M rec/s (≈70 MB/s): the single-machine CPU is the limit |
| Replication factor (6 partitions) | RF=1 1.14M, RF=2 0.85M, RF=3 0.70M rec/s: each extra replica costs CPU on the same machine. acks=1 (0.76M) ≈ acks=all for the same reason |
| Idempotence | off: 0.74M rec/s vs 0.70–0.85M with it on in the same setup: the dedup check (a hash lookup per batch) is within run-to-run noise |
| Batch size | 1 → 3.7k, 10 → 37k, 100 → 278k, 500 → 567k, 2000 → 1.0M rec/s: per-request cost dominates small batches |
| Record size | 100 B: 85 MB/s; 1 KB: 154 MB/s; 10 KB: 238 MB/s |
| Consumer | one consumer, 6 partitions: 1.41M rec/s |
| fsync each append | 0.67M rec/s (macOS `fsync` does not flush the drive cache, so this understates its cost) |

The first run of this sweep was invalid. The same configuration measured
729k and 169k rec/s in one session, because the 8 GB machine was swapping (a
Docker VM, plus one cluster accumulating ~60 topics over the run). The
benchmark now uses a fresh cluster per configuration, and was rerun with
Docker stopped. As a sanity check, the identical configuration (6 partitions,
RF=3, batch 500) appears in four sweeps and measures 567k–847k.

![recovery](../results/bench/recovery.svg)

**Recovery time** runs from the leader kill to the first committed write on
the new leader. It is the median of 3 trials per setting.

| Broker session timeout | Detection | Election | Catch-up | Total |
|---|---:|---:|---:|---:|
| 1000 ms | 878 ms | 16 ms | 81 ms | 0.97 s |
| 2000 ms | 1940 ms | 140 ms | 47 ms | 2.13 s |
| 4000 ms | 3997 ms | 28 ms | 55 ms | 4.07 s |

* **Detection** is the session timeout minus the time since the last
  heartbeat. It is the knob that trades failover speed against false
  failovers.
* **Election** is the Raft commit of `BrokerDown` plus the new leader learning
  its role on its next heartbeat (≤ 200 ms).
* **Catch-up** is the followers' first fetch from the new leader advancing the
  HW.

**Caveats**

* Everything runs on one machine: throughput is CPU-bound, and the network
  costs nothing.
* Variation between runs is about ±20%.
* Latency percentiles from the unthrottled producer mostly measure client
  queueing.
* macOS `fsync` does not flush the drive cache, so `fsync=each` looked free.

## 6. Guarantees

* **At-least-once delivery to consumers.** Offsets are committed after
  processing. A crash re-delivers what was processed since the last commit;
  nothing is skipped.
* **No duplicates from producer retries.** Idempotent producers (default)
  never append a record twice, including across leader failover, within one
  producer session.
* **Ordering.** Records are totally ordered within a partition, and therefore
  per key. There is no order across partitions.
* **Durability.** An `acks=all` record is on every ISR member (at least
  min ISR = 2) before it is acknowledged. A committed record survives while
  one in-sync replica holding it survives.
* **Single owner.** A failed leader's lease has expired before it is
  replaced, so there are never two active leaders after a failure. When
  leadership is moved back to a healthy preferred replica, the old leader may
  accept writes for up to one heartbeat (200 ms), but cannot commit anything
  the new leader lacks; those writes are retried. One consumer per partition
  per generation.
* **Ownership service.** It tolerates 1 of 3 nodes failing.

## 7. Limitations and remaining work

* Re-run the benchmarks with brokers on separate RCE machines, plus fsync on
  Linux.
* No broker log retention or compaction; no transactions (so no exactly-once
  processing); fixed controller quorum (no Raft membership changes); no TLS.

## 8. Reproducing

See [README.md](../README.md):

* `./build/elog-demo all` runs every demonstration with its checker;
* `./build/elog-bench throughput` and `./build/elog-bench recovery`
  regenerate §5 (JSON + SVG plots).
