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
| Leader election | 3-node Raft controller (own implementation). On broker session expiry it commits `BrokerDown`: the first live ISR member becomes leader with **epoch + 1**. No unclean election |
| Leader balance | once a partition's preferred (first-listed) replica has been alive and in the ISR for 10 s, the controller commits `ElectPreferred` to give it back the leadership (epoch + 1). Without it, the first broker back after a failure or full restart would lead everything |
| Fencing | (1) every Produce/Fetch/ReplicaFetch carries the leader epoch, stale ones are rejected; (2) broker lease: a leader stops serving before the controller may replace it; (3) broker epoch: a zombie must re-register as a new incarnation |
| Divergence | follower sends the epoch of its last record; leader answers with that epoch's end offset in its log; follower truncates the uncommitted tail (Kafka KIP-101/279) |
| Consumer groups | eager rebalance coordinated by the controller; generation bumps when every member has rejoined; commits are fenced by generation and ownership; offsets stored in the Raft state machine |

## 3. Implementation

About 9,500 lines, all C++ apart from the protocol definition: system 5,400, test harness 2,750, unit tests
930, proto 460.

| Module | Contents |
|---|---|
| `src/storage` | log segments, index, recovery, leader-epoch cache |
| `src/raft` | Raft node (election, replication, commit, apply) + durable log/meta |
| `src/controller` | replicated state machine (brokers, topics, partitions, groups, offsets), gRPC service, liveness |
| `src/broker` | partition replica (HW, ISR, fencing, divergence), broker service, fetcher threads |
| `src/client` | producer, group consumer, controller client, metadata cache |
| `src/tools` | `elog-admin`, `elog-producer`, `elog-consumer` |
| `src/harness` | `elog-cluster` (launcher), `elog-demo` (fault injection), `elog-check` (checker), `elog-bench` (benchmarks + SVG plots) |

**Testing.** There are 21 GoogleTest cases:

* storage: CRC vector, round trip, segment roll, index recovery, torn tail,
  corrupt record, truncation, follower append validation;
* controller state machine: placement, failover epoch bump, no unclean
  election, restart fencing, AlterIsr validation, preferred-leader election
  (only once in sync, never on a stale version), rebalance exclusivity and
  generation fencing, determinism across replicas;
* Raft: single leader, replication, leader loss, restart catch-up, no progress
  without a majority;
* in-process cluster: produce across a leader kill with every acknowledged
  record checked at its offset, and group rebalance + resume.

The suite is stable over 5 consecutive runs. Besides Apple clang, the code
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
| Leader failure (kill) | SIGKILL leader of `orders-0` at 5k rec/s | broker 2 elected at epoch 1. Produce with the old epoch → `FENCED_LEADER_EPOCH`. Restarted broker rejoined as follower and was re-added to the ISR. Recovery 2.01 s = detection 1930 + election 63 + catch-up 14 ms | 75,001 acked, 0 missing, 0 wrong offset, 0 order violations, 0 lost |
| Leader failure (pause) | SIGSTOP the leader for 5 s, then SIGCONT | lease expired while frozen. On waking: `broker_fenced` → re-register → `became_follower was_leader=1`. Recovery 2.56 s | 75,001 acked, 0 missing, 0 lost |
| Consumer restart | SIGKILL consumer mid-stream, restart | each partition resumed **exactly** at its committed offset (6596 / 11387 / 8515). 2,920 records re-delivered (processed after the last commit), 0 skipped. First record 4.7 s after restart (old member's session had to expire) | 60,000 acked, 0 lost, 0 gaps |
| Rebalancing | c1 → +c2 → +c3 → c2 leaves → c3 crashes | 5 generations. Rebalance completion 715 / 700 ms on join, 721 ms on leave, 367 ms after session expiry (crash detected 4.04 s after kill, 4 s timeout). Each partition had exactly one owner per generation | 90,001 acked, 0 lost, 0 gaps, 0 ownership conflicts, 421 re-delivered |
| Controller failover | SIGKILL Raft leader | new controller in 588 ms; 0 broker leases lost; ≈2,500 acks in every 500 ms window through the election; restarted node caught up | 70,001 acked, 0 lost |
| Full cluster restart | SIGKILL all 3 controllers + all 3 brokers at once, restart them | brokers registered 0.52 s and every partition fully in sync 1.38 s after the restart. All 50,000 pre-crash records readable at the same offsets; committed offsets unchanged (7860 / 10096 / 10100) and the consumer resumed exactly there. The first broker back led every partition; 11.3 s after the restart two leaderships moved back to their preferred replicas while 5k rec/s of new writes ran (0 failed) | 125,001 acked (2 producers), 0 missing, 0 lost, 0 gaps, 1,587 re-delivered |

The cluster also runs under Docker Compose (`docker/`): a killed leader
container is replaced at epoch 1, writes continue, and the restarted container
rejoins the ISR.

The demos found and fixed three real bugs:

1. **Controller registration race.** A re-registered broker could be declared
   dead immediately because its liveness timestamp was stale.
2. **Producer hung on a frozen leader.** A request to a SIGSTOPped leader
   waited for the whole RPC deadline (6 s → 2 s).
3. **Unbounded re-delivery after a crash.** Without `max_poll_records`
   (500), 13k records were re-delivered after a crash; with it, 1.6k.
4. **Leadership piled onto one broker.** The full-restart demo showed every
   partition led by whichever broker re-registered first, for good. This led
   to preferred-leader election (§2).

## 5. Performance

Setup: a single 8-core laptop running all processes. Loopback network, shared
SSD. 100-byte values, 1,000 keys, one producer process, median of 3 runs.

![throughput](../results/bench/throughput.svg)

| Sweep | Result |
|---|---|
| Partitions (RF=3, acks=all, batch 500) | 1 → 481k rec/s; 2 → 638k; 3 → 670k; 6 → 638k; 12 → 721k. Saturates near 0.7M rec/s (≈70 MB/s): the single-machine CPU is the limit |
| Replication factor (6 partitions) | RF=1 1.76M, RF=2 1.07M, RF=3 0.86M rec/s: each extra replica costs CPU on the same machine. acks=1 ≈ acks=all for the same reason |
| Batch size | 1 → 4.6k, 10 → 39k, 100 → 239k, 500 → 601k, 2000 → 868k rec/s: per-request cost dominates small batches |
| Record size | 100 B: 69 MB/s; 1 KB: 161 MB/s; 10 KB: 135 MB/s |
| Consumer | one consumer, 6 partitions: 495k rec/s |

![recovery](../results/bench/recovery.svg)

**Recovery time** runs from the leader kill to the first committed write on
the new leader. It is the median of 3 trials per setting.

| Broker session timeout | Detection | Election | Catch-up | Total |
|---|---:|---:|---:|---:|
| 1000 ms | 929 ms | 178 ms | 15 ms | 1.12 s |
| 2000 ms | 1892 ms | 70 ms | 34 ms | 2.03 s |
| 4000 ms | 3953 ms | 21 ms | 77 ms | 4.05 s |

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

* **At-least-once delivery.** Offsets are committed after processing. A crash
  re-delivers what was processed since the last commit; nothing is skipped.
  Producer retries may also duplicate records.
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
* No log retention or compaction, no Raft snapshots, no idempotent producer
  (so no exactly-once), no TLS.

## 8. Reproducing

See [README.md](../README.md):

* `./build/elog-demo all` runs every demonstration with its checker;
* `./build/elog-bench throughput` and `./build/elog-bench recovery`
  regenerate §5 (JSON + SVG plots).
