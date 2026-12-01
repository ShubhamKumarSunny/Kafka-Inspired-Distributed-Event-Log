# elog — a Kafka-style distributed event log in C++

[![CI](https://github.com/ShubhamKumarSunny/Kafka-Inspired-Distributed-Event-Log/actions/workflows/ci.yml/badge.svg)](https://github.com/ShubhamKumarSunny/Kafka-Inspired-Distributed-Event-Log/actions/workflows/ci.yml)

A replicated, partitioned, append-only event log written from scratch in **C++17 and gRPC**. It has brokers,
a **Raft** ownership service (our own implementation, with Pre-Vote and snapshots), producers with
**idempotent** retries, and consumer groups. A correctness checker verifies every fault-injection run: kill
leaders, freeze them, kill consumers, kill the Raft leader, kill the whole cluster.

DS course project #28 · Rajai Tarun Kanaiyalal (2025201034), Shubham Kumar Sunny (2025201025)

**Report:** [REPORT.md](REPORT.md) · **Slides:** [presentation.pptx](presentation.pptx) ([PDF](presentation.pdf))

## Highlights

* **Replication with a commit watermark.** Followers pull from the leader. The high watermark is the slowest
  in-sync replica's log end, and consumers read only below it. `acks=all` returns once the watermark passes
  the batch. [`partition.cc`](src/broker/partition.cc)
* **Never two leaders.** Three independent fences: a leader epoch on every request, a broker lease that
  expires *before* the controller may replace a broker, and a broker epoch that forces a frozen "zombie" to
  re-register. [`REPORT.md §4.5`](REPORT.md#45-making-sure-there-are-never-two-leaders)
* **Our own Raft.** Elections, log replication, the §5.4.2 commit rule, **Pre-Vote** (a restarting node cannot
  depose a healthy leader), and **snapshots with `InstallSnapshot`** (the log is compacted; lagging nodes catch
  up from a snapshot). [`raft.cc`](src/raft/raft.cc)
* **No duplicates from retries, even across failover.** Producers get an id from Raft and number their
  records. The dedup state is rebuilt from the replicated records, so a *new* leader recognises a retry of a
  batch the old leader appended. [`producer_state.h`](src/storage/producer_state.h)
* **Consumer groups.** Rebalancing with exactly one owner per partition per generation, commits fenced by
  generation, and offsets stored in the Raft state machine.
* **Durable storage.** Segmented log, CRC-32 per record, sparse offset index, torn-tail recovery, and
  leader-epoch-based truncation of divergent followers (Kafka KIP-101/279).
* **Leaders stay balanced.** Preferred-leader election moves leadership back once a restarted broker is in
  sync.
* **Evidence, not claims.** 28 GoogleTest cases, 6 fault-injection demos each checked record by record,
  benchmarks, Docker Compose, and CI on Ubuntu.

## Architecture

```mermaid
flowchart LR
  P["Producer<br/>hash(key) → partition<br/>producer id + sequence"]
  subgraph CTL["Ownership service — 3 × elog-controller (Raft)"]
    direction TB
    C1["controller-1"] <--> C2["controller-2 (leader)"] <--> C3["controller-3"]
    SM["replicated state machine:<br/>brokers + epochs · partitions: leader, epoch, ISR<br/>groups · generations · committed offsets · producer ids"]
  end
  subgraph BR["Brokers — partition orders-0, RF=3"]
    direction TB
    L["broker-1: leader, epoch 3<br/>[0 1 2 3 4 | 5 6]  ← HW"]
    F2["broker-2: follower"]
    F3["broker-3: follower"]
    F2 -- "ReplicaFetch(offset, epoch)" --> L
    F3 -- "ReplicaFetch(offset, epoch)" --> L
  end
  G["Consumer group<br/>one owner per partition<br/>commit after processing"]
  P -- "Produce(epoch, pid, seq)" --> L
  L -- "Fetch (only below HW)" --> G
  BR -- "heartbeat → lease + partition state" --> CTL
  L -- "AlterIsr" --> CTL
  G -- "JoinGroup / Heartbeat / CommitOffsets" --> CTL
```

### How a write becomes durable (`acks=all`)

```mermaid
sequenceDiagram
  participant P as Producer
  participant L as Leader (epoch e)
  participant F as Followers (ISR)
  P->>L: Produce(epoch e, pid 7, seq 500..999)
  L->>L: dedup check, append at offsets 1200..1699
  F->>L: ReplicaFetch(offset 1200)
  L-->>F: records 1200..1699
  F->>L: ReplicaFetch(offset 1700), i.e. it holds everything below 1700
  L->>L: HW = min LEO over ISR = 1700
  L-->>P: OK, base offset 1200
  Note over P,L: if this reply is lost, the retry carries seq 500..999 again<br/>→ answered with offset 1200, no second copy (even on a new leader)
```

### What happens when the leader dies

1. Broker-1 stops heartbeating. It stops serving at once, because its lease expired; the controller declares
   it dead only after the same timeout.
2. The Raft leader commits `BrokerDown`. The first in-sync follower becomes leader with **epoch + 1**. Only an
   ISR member is ever chosen, and an ISR member holds every committed record.
3. Producers and consumers get `NOT_LEADER` or `FENCED_LEADER_EPOCH`, refresh their metadata, and retry on the
   new leader.
4. Broker-1 comes back. Its old epoch is rejected, it re-registers as a follower, truncates any uncommitted
   tail it alone had, and catches up.
5. Once it has been back in the ISR for 10 s, the controller gives it back the leaderships it is preferred
   for.

## Guarantees

| Property | How |
|---|---|
| An acknowledged write survives while one in-sync replica survives | HW = min LEO over the ISR; `min.insync.replicas`; no unclean election |
| No duplicates in the log from producer retries | producer ids + per-partition sequences, rebuilt from replicated records |
| Total order within a partition (so per key); none across partitions | one in-flight batch per partition; key hashing |
| At-least-once delivery to consumers | offsets committed after processing; a crash re-delivers since the last commit |
| At most one consumer per partition per generation | eager rebalance; commits fenced by generation |
| The ownership service tolerates 1 of 3 failures | Raft majority |

## Results

Every demo starts a fresh 3-controller + 3-broker cluster, injects a fault while traffic flows, and then runs
the checker. The checker compares every acknowledged record with the log (it must be at its acknowledged
offset) and with what consumers processed: no loss, no gaps, per-key order, one owner per partition per
generation.

| Demo (`./build/elog-demo <name>`) | Fault | Result |
|---|---|---|
| `leader-failure --mode=kill` | SIGKILL a partition leader at 5k rec/s | new leader at epoch 1; old epoch rejected; recovery **1.98 s** (detection 1.88 s, election 14 ms, catch-up 90 ms); 75,001 acked = 75,001 in the log |
| `leader-failure --mode=pause` | SIGSTOP the leader (a zombie), resume later | its lease ran out while frozen; on waking it was fenced and rejoined as a follower; 0 lost, 0 duplicates |
| `consumer-restart` | SIGKILL a consumer mid-stream | resumed exactly at the committed offsets; records after them re-delivered, none skipped |
| `rebalance` | consumers join, leave, crash | 5 generations, 0 ownership conflicts, 0 gaps |
| `controller-failover` | SIGKILL the Raft leader | new controller in ≈0.5 s; 0 broker leases lost; the restarted node caught up via `InstallSnapshot` without disturbing the leader |
| `cluster-restart` | SIGKILL all 6 nodes at once | all records readable at the same offsets, committed offsets unchanged, fully in sync 1.4 s after restart; leaders rebalanced during new writes |

Across all six runs: **0 acknowledged records lost, 0 duplicates in the log** (records in log = records
acknowledged).

**Performance** (one 8-core laptop running all 6 processes plus the client, so throughput is CPU-bound;
100-byte records, `acks=all`, RF=3, 6 partitions unless stated; median of 3 runs, each configuration on
a fresh cluster):

| | records/s | MB/s |
|---|---:|---:|
| RF=3, batch 500 | 0.70–0.85M | 70–85 |
| RF=1 / RF=2 / RF=3 | 1.14M / 0.85M / 0.70M | 114 / 85 / 70 |
| idempotence off (same setup) | 0.74M (no measurable dedup cost) | 74 |
| batch 1 / 10 / 100 / 2000 | 3.7k / 37k / 278k / 1.0M | |
| 1 KB / 10 KB records | 154k / 24k | 154 / 238 |
| one consumer | 1.41M | 141 |

| Leader-failover recovery (median of 3) | detection | election | catch-up | total |
|---|---:|---:|---:|---:|
| session timeout 1 s | 878 ms | 16 ms | 81 ms | **0.97 s** |
| session timeout 2 s | 1940 ms | 140 ms | 47 ms | **2.13 s** |
| session timeout 4 s | 3997 ms | 28 ms | 55 ms | **4.07 s** |

Failure detection dominates recovery: the session timeout is the knob that trades failover speed against
false failovers. Election takes at most one broker heartbeat (200 ms). Plots:
[`throughput.svg`](results/bench/throughput.svg), [`recovery.svg`](results/bench/recovery.svg).

## Quick start

Needs CMake ≥ 3.16, a C++17 compiler and gRPC C++. On Ubuntu 24.04:
`apt install build-essential cmake ninja-build pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc`.
Elsewhere, point CMake at a gRPC install with `-DCMAKE_PREFIX_PATH=...`.

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
./build/elog_tests                  # 28 unit + integration tests (or: ctest in build/)

./build/elog-cluster start --fresh  # 3 controllers (7001-7003) + 3 brokers (9001-9003), logs in run/cluster
./build/elog-admin create-topic orders --partitions=3 --rf=3
./build/elog-producer --topic=orders --count=100000 --ack-log=acks.csv
./build/elog-consumer --group=g1 --topics=orders --id=c1 --log=consumed.csv --idle-exit-ms=2000
./build/elog-admin describe orders          # leader, epoch, ISR per partition
./build/elog-admin describe-group g1        # generation, assignment, committed offsets
./build/elog-admin broker-logs              # LEO / HW / epochs / dedup state of every replica
./build/elog-admin status                   # Raft role, term, commit index, snapshot of each controller
./build/elog-cluster kill broker 2          # or pause / resume / restart; controllers too
./build/elog-cluster stop

./build/elog-demo all                       # all six fault-injection demos + checker
./build/elog-bench throughput               # benchmarks → results/bench/*.json, *.svg
```

Every process writes machine-readable `EVENT ts=... type=...` lines: elections, fencing, ISR changes,
truncations, rebalances, duplicate batches, snapshots. The demos use them for timing.

**Docker Compose** runs the same cluster in containers:

```sh
C=--controllers=controller1:7001,controller2:7001,controller3:7001
docker compose -f docker/docker-compose.yml up -d --build
docker compose -f docker/docker-compose.yml run --rm tools elog-admin $C create-topic orders --partitions=3 --rf=3
docker compose -f docker/docker-compose.yml run --rm tools elog-producer $C --topic=orders --count=50000
docker compose -f docker/docker-compose.yml kill broker1     # fault injection; `start broker1` brings it back
docker compose -f docker/docker-compose.yml down -v
```

## Problems the tests and demos caught

Each of these was found by a demo, the checker or a test, and then fixed:

1. **A re-registering broker was declared dead at once.** The controller's liveness timer for it was stale.
   Fixed by refreshing it before the registration is proposed.
2. **Producers hung for 6 s on a frozen leader.** The RPC deadline was too long; now a hung leader is abandoned
   after 2 s.
3. **A crashed consumer re-delivered 13k records.** Without `max_poll_records` it committed only after huge
   polls; now it re-delivers at most ~1.6k.
4. **Leadership piled onto one broker after a restart.** The first broker back kept every leadership. Fixed
   with preferred-leader election.
5. **A retried batch could be half present on a new leader.** Replication is byte-limited, so a follower can
   hold only the first records of a batch when the leader dies. The leader now appends only the missing
   records.
6. **A restarting controller deposed a healthy leader.** It timed out before heartbeats reached it and raised
   the term. Fixed with Raft Pre-Vote; the regression test fails 3/3 without it.
7. **Retries stored records twice.** Before idempotence, the leader-kill demo ended with 75,008 records in the
   log for 75,001 acknowledged. Fixed with the idempotent producer.
8. **The first benchmark run was invalid.** The laptop was swapping, so one configuration measured both 729k
   and 169k rec/s. Each configuration now runs on a fresh cluster.

## Repository layout

```
proto/elog.proto      wire protocol: Broker, Controller and Raft services; replicated commands
src/storage/          segments, sparse index, recovery, leader-epoch cache, producer (dedup) state
src/broker/           partition replica (HW, ISR, fencing, divergence, dedup), broker service
src/raft/             Raft node (Pre-Vote, snapshots) and its durable storage
src/controller/       replicated state machine, controller service, liveness, preferred leaders
src/client/           idempotent producer, group consumer, controller client, metadata cache
src/tools/            elog-admin, elog-producer, elog-consumer
src/harness/          elog-cluster, elog-demo, elog-check, elog-bench (+ JSON, SVG plots)
tests/                GoogleTest: storage, state machine, Raft, in-process cluster
docker/               Dockerfile + docker-compose (3 controllers + 3 brokers)
.github/workflows/    CI: Ubuntu build, tests, two fault-injection demos
REPORT.md             project report: design, tests, demos, performance, guarantees, limitations
presentation.pptx     project slides (also as presentation.pdf)
```

## Documentation

* [REPORT.md](REPORT.md): the project report, with design, tests, demos, performance, guarantees and
  limitations.
* [presentation.pptx](presentation.pptx) ([PDF](presentation.pdf)): the project slides.

## Limitations and known issues

Not built yet:

* No broker-side log retention, compaction or compression.
* No transactions, so no exactly-once *processing*.
* A fixed 3-node controller quorum. Partition counts can't change, and replicas can't be moved to new brokers.
* Eager rebalancing only. No TLS or authentication.
* All measurements so far are from one machine.

Known issues (details in [REPORT.md §10](REPORT.md#10-limitations-and-known-issues)):

* No size check when writing: a record over 16 MiB is accepted but can't be replicated or read, which freezes
  its partition.
* No check-quorum in Raft: a controller leader cut off from the other two doesn't step down by itself.
* A leader that is slow but alive keeps its leadership, and a consumer whose processing hangs keeps its
  partitions.
