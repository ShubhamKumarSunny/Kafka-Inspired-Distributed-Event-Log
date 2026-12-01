# Kafka-Inspired Distributed Event Log

## Project Report

**Team:** Rajai Tarun Kanaiyalal (2025201034), Shubham Kumar Sunny (2025201025)
**Language:** C++17

---

## Summary

For this project we built a small version of Apache Kafka from scratch in C++. Programs can write messages
("events") into it, and other programs can read them back in the same order, even if some of the machines
fail along the way.

Messages are grouped into topics, and each topic is split into partitions. Every partition is an
append-only log stored on disk and copied to three servers (brokers). One copy is the leader and the
other two follow it. A message is only confirmed to the sender once all the up-to-date copies have it.
A separate group of three controller servers decides which broker leads each partition. The controllers
agree with each other using the Raft consensus algorithm, which we implemented ourselves.

To check that it actually works, we wrote a test harness that kills, freezes and restarts servers while
data is flowing, and a checker program that compares every confirmed message against what is stored and
what was read. In all six of our failure experiments, no confirmed message was lost and no message was
stored twice. On a single laptop the system handled around 700,000 small messages per second with three
copies of every message, and it recovered from a leader crash in about 2 seconds.

## 1. Introduction

### 1.1 The problem

In a typical company application, many separate services need to know about the same events. When a
customer places an order, the payment service, the warehouse service, the email service and the analytics
service all need to hear about it. If every service sends events directly to every other service, the
connections become a mess, and if one receiver is down for a few minutes, its events are simply lost.

The common solution is to put an event log in the middle. Services that produce events write them to the
log, and services that need them read from the log at their own pace. The log keeps the events, so a
service that was down can continue from where it stopped. Apache Kafka is the most widely used system of
this kind.

Our task (problem statement 28) was to build such a log in the style of Kafka:

* brokers store topics as partitioned, append-only logs with offsets;
* producers choose a partition by hashing the record key;
* each partition has a leader and replicated followers, and a commit watermark limits what consumers can
  read;
* consumer groups share partitions and keep durable committed offsets;
* a small consensus-based ownership service replaces a failed leader without ever having two active
  leaders.

The system had to survive leader failures, consumer restarts and rebalancing without losing committed
records, and we had to measure throughput and recovery time and state the guarantees clearly.

### 1.2 Why this is harder than it looks

Storing messages on one computer is easy. Doing it on several computers that can fail at any time is not.
The difficulties we had to deal with were:

* **Machines fail independently.** One server can crash while the others carry on.
* **You cannot tell a dead machine from a slow one.** Over a network, both just stop answering. All you
  can do is wait for a timeout and then suspect that it is dead, and sometimes that guess is wrong.
* **A frozen machine can wake up.** A server that was paused (for example by a long garbage collection
  pause or a paused virtual machine) continues as if nothing happened and may still believe it is the
  leader.
* **Replies get lost.** If the confirmation for a write is lost, the sender does not know whether the
  write happened, so it retries, and the message may end up stored twice.
* **Files can be half-written.** A crash in the middle of writing leaves a broken record at the end of a
  file.

### 1.3 Our goals

These are the goals from our proposal, which we kept throughout:

1. Partitioned, append-only storage on disk, with an offset index, readable after a restart.
2. Key-based routing, so that records with the same key stay in order.
3. Replication with a commit watermark: followers fetch from the leader, and consumers only see records
   below the watermark.
4. Safe leader replacement through a 3-node Raft service that detects failures, elects a new leader, and
   fences the old one with epochs.
5. Consumer groups with partition assignment, rebalancing, and committed offsets that survive restarts.
6. Clearly stated semantics: at-least-once delivery and total order within a partition.
7. Measured behaviour: demonstrations of leader failure, consumer restart and rebalancing, a check that
   committed records survive, and measurements of throughput and recovery time.

In the end we went a bit beyond the proposal: we added idempotent producers (so retries do not create
duplicates), Raft snapshots and Pre-Vote, broker leases, preferred-leader election, and three more
failure demonstrations (freezing a leader, killing the Raft leader, and restarting the whole cluster).

---

## 2. Background: the main ideas

This section explains the terms used in the rest of the report.

**Record.** One message: a key (optional), a value, and a timestamp. For example, key `customer-42` and
value `order 81 placed`.

**Topic, partition, offset.** A topic is a named stream of records, such as `orders`. It is split into a
fixed number of partitions (`orders-0`, `orders-1`, ...). Each partition is an ordered list where records
are only ever added at the end. A record's position in its partition is its offset (0, 1, 2, ...), which
never changes. Partitions are what allow many machines to work in parallel.

**Broker, replica, leader, follower.** A broker is a server that stores partitions. Each partition is
stored on several brokers; each copy is a replica. The number of copies is the replication factor (we use
3). One replica is the leader and accepts all writes; the others are followers and copy the leader.

**LEO, ISR and the high watermark.** The log end offset (LEO) of a replica is the offset its next record
will get. The in-sync replicas (ISR) are the replicas that are keeping up with the leader. The high
watermark (HW) is the smallest LEO among the ISR. Every record below the HW is stored on every in-sync
replica, so we call it *committed*. Consumers are only allowed to read committed records.

```
   leader     (LEO 7):  [0][1][2][3][4][5][6]
   follower A (LEO 5):  [0][1][2][3][4]
   follower B (LEO 6):  [0][1][2][3][4][5]
                                   HW = min(7, 5, 6) = 5   → offsets 0 to 4 are committed
```
*Figure 1: how the high watermark is computed.*

**acks and min.insync.replicas.** With `acks=1` the leader confirms a write as soon as it has stored it
itself (fast, but the write is lost if the leader dies before the followers copy it). With `acks=all` it
waits until the HW has passed the write. `min.insync.replicas` (2 in our setup) stops `acks=all` from
quietly meaning "one copy": if fewer than 2 replicas are in sync, such writes are refused.

**Consensus and Raft.** Consensus means getting several machines to agree on decisions even when some of
them fail. Raft does this with a leader and majority voting. With 3 nodes, any decision needs 2 of them,
and since any two majorities share at least one node, two conflicting decisions can never both win. So 3
nodes can survive 1 failure.

**Epochs and fencing.** Each time a partition gets a new leader, its leader epoch goes up by one. Every
request carries the epoch the sender believes is current, and requests with an old epoch are rejected.
This "fences off" an old leader that has not yet realised it was replaced.

**Consumer groups and delivery guarantees.** A consumer group is a set of consumers that share the
partitions of a topic, with each partition read by exactly one member. The group saves a committed offset
per partition ("we have processed everything before this offset"). If a consumer saves its offset only
after processing, a crash can cause some records to be processed again but never skipped. This is called
*at-least-once* delivery.

---

## 3. Overall design

### 3.1 Components

A cluster consists of three controller processes and (in our setup) three broker processes, plus client
programs.

```
            ┌────────────── Ownership service: 3 controllers (Raft) ───────────────┐
            │ controller-1  ◄──►  controller-2 (leader)  ◄──►  controller-3        │
            │ Same state on all three: brokers, partition leaders, epochs,         │
            │ ISRs, consumer groups, committed offsets, producer ids               │
            └───────────▲───────────────────────▲──────────────────────────────▲───┘
        registration,   │  AlterIsr             │       join group,            │
        heartbeats      │                       │       commit offsets         │
┌──────────┐       ┌────┴───────────────────────┴──────────────┐        ┌──────┴─────────┐
│ producer │ ────► │ broker-1: orders-0 leader [0 1 2 3 4|5 6] │ ─────► │ consumer group │
│ hash(key)│       │ broker-2: orders-0 follower (fetches)     │        │ reads below HW │
└──────────┘       │ broker-3: orders-0 follower (fetches)     │        └────────────────┘
                   └───────────────────────────────────────────┘
```
*Figure 2: the main components and how they talk to each other.*

| Process | Count | Job |
|---|---|---|
| `elog-controller` | 3 | Runs Raft, stores cluster metadata, detects dead brokers and consumers, elects partition leaders, coordinates consumer groups, stores committed offsets, hands out producer ids |
| `elog-broker` | 3 (any number) | Stores partition replicas on disk, handles reads and writes, replicates data as leader or follower |
| Client library | - | Producer, consumer, metadata cache and controller client, used by applications and tools |
| Tools | - | `elog-admin`, `elog-producer`, `elog-consumer` |

All communication uses gRPC with Protocol Buffers. There are three services: `Broker` (produce, fetch,
replica fetch, list offsets, describe), `Controller` (register, heartbeat, AlterIsr, create topic,
metadata, producer ids, the consumer-group calls, status) and `Raft` (vote, append entries, install
snapshot). In a local cluster the controllers listen on ports 7001 to 7003 and the brokers on 9001 to
9003.

### 3.2 Why we separated the controller from the data

The most important design choice was to use consensus only for decisions, not for the data itself.
Messages arrive hundreds of thousands of times per second, while leadership changes happen only when
something fails. Running Raft for every message would be expensive. So we use Raft in the controller,
which makes decisions like "broker 2 now leads orders-0 at epoch 1", and for the messages we use simple
leader/follower copying with the ISR and high watermark. Kafka's newer KRaft mode makes the same split.

There is a second advantage. A majority-based system needs 2f + 1 copies to survive f failures, while the
ISR approach needs only f + 1, because the set of in-sync replicas is itself stored safely in Raft. The
price is that a write has to wait for the slowest replica that is still in sync, instead of the median one.

### 3.3 How brokers learn what to do

Brokers never decide on their own who leads a partition. Every 200 ms each broker sends a heartbeat to
the controller, and the reply lists every partition the broker stores, with its current leader, epoch,
ISR and a version number. The broker then becomes leader or follower accordingly. Old information (an
older epoch, or the same epoch with an older version) is ignored, so a delayed reply can never undo a newer
decision.

---

## 4. Design in detail

### 4.1 Storage

Each partition replica is a directory of segment files. A segment is a `.log` file of records plus a
`.index` file. A new segment is started when the current one reaches 64 MiB, and segments are named after
their first offset (as a 20-digit number), so sorting the names sorts them by offset.

Every record is stored in this layout (all integers little-endian):

| Field | Size | Purpose |
|---|---|---|
| length | 4 bytes | How many bytes follow, so a reader knows how much to read |
| CRC-32 | 4 bytes | Checksum of everything after it, to detect damage |
| offset | 8 bytes | The record's offset, so recovery and followers can check offsets are consecutive |
| leader epoch | 4 bytes | Epoch of the leader that wrote it, used to repair diverged logs (4.3) |
| timestamp | 8 bytes | When it was produced |
| producer id | 8 bytes | For duplicate detection (4.6), or -1 |
| sequence | 4 bytes | Producer's sequence number in this partition, or -1 |
| key length + key | 4 + K | |
| value length + value | 4 + V | |

So each record has 48 bytes of overhead. We send records over the network in exactly this format, so a
broker never has to decode what it serves. Followers and consumers check every CRC themselves.

The `.index` file is a sparse index: one entry (relative offset, byte position) for roughly every 4 KiB of
records. To read from offset N we binary-search the segment list, binary-search the index, and then scan at
most about 4 KiB. In one of our runs, a segment with 7.5 MB of records had an index of only 14 KB.

**Recovery after a crash.** When a broker starts, older (sealed) segments are trusted after a quick check
of their index (the index is rebuilt if anything looks wrong). The newest segment is read record by record,
and the first record that is incomplete, fails its CRC, or has an unexpected offset marks the end of the log.
The file is truncated at that point. If this replica is a follower, it simply fetches the missing records
again from the leader.

**Durability.** By default each broker calls `fsync` once per second, like Kafka. This is safe because a
killed process loses nothing (the data is still in the operating system's page cache), and an acknowledged
`acks=all` record is on at least two machines anyway. A `--fsync=each` option is available for stricter
single-machine durability.

**Other files** in each partition directory:

* `leader-epoch-checkpoint`: pairs of (epoch, start offset), for example `0 0` and `2 20000`, meaning
  offsets from 20,000 onwards were written in epoch 2;
* `producer-snapshot`: the duplicate-detection state (4.6) as of some offset;
* `hw-checkpoint`: the last saved high watermark.

Small files like these are always replaced safely: write a temporary file, `fsync` it, rename it over the
old one, then `fsync` the directory. A crash at any point leaves either the old or the new version.

### 4.2 Replication and the high watermark

Replication is pull-based: each broker runs one fetcher thread per follower partition, which keeps sending
`ReplicaFetch(fetch_offset = my LEO, last_fetched_epoch, leader_epoch)` to the leader.

We chose pull over push because the follower controls its own pace, the leader does not need a queue per
follower, the consumer read path is reused, and each fetch tells the leader exactly how far the follower has
got. To keep latency low we use long polling: if there is nothing new, the leader holds the request for up to
500 ms on a condition variable and answers as soon as new records arrive.

The leader records each follower's LEO from its fetch requests and sets the HW to the minimum LEO over itself
and the ISR. The HW only moves forward. A produce request with `acks=all` waits until the HW passes its last
record, or until the leader loses leadership (answer `NOT_LEADER`), or until a timeout (answer
`REQUEST_TIMED_OUT`). Consumers are only sent records below the HW.

**Changing the ISR.** Every 100 ms the leader checks its followers. A follower that has not caught up for
3 seconds is removed from the ISR, and a follower whose LEO has reached the HW (and the start of the current
epoch) is added back. The leader asks the controller to make the change (`AlterIsr`), and the controller only
accepts it if the request has the current broker epoch, leader epoch and partition version.

One subtle rule: while an ISR addition is waiting for the controller's answer, the new member already counts
when computing the HW. Otherwise the controller might already consider that replica in sync while the leader
moves the HW past it, and if the leader then died, that replica could be elected without all the committed
records.

### 4.3 Repairing a log after a leader change

A new leader may not have some records that the old leader wrote but never committed. When the old leader
comes back as a follower, those extra records have to be removed.

The simple approach would be "truncate to your high watermark on restart". We avoided it because followers
learn the HW one round trip late, so they can end up deleting records that were already committed (this is
the problem that Kafka's KIP-101 describes). Instead, a follower sends the epoch of its last record with
every fetch. The leader looks up where that epoch ends in its own log, using its epoch cache. If the follower
has more records than that, the leader answers "diverging" with the correct end offset, and the follower
truncates to that point and fetches again. Committed records are never removed this way, because they are
on every in-sync replica and the new leader was one of them.

### 4.4 The controller and our Raft implementation

**Raft.** Our Raft implementation (about 1,000 lines including its storage code) includes:

* leader election with random election timeouts between 400 and 800 ms, and heartbeats every 80 ms;
* log replication with the usual consistency check on the previous entry, plus a `conflict_index` hint so a
  lagging follower can be repaired in fewer round trips;
* the commit rule from section 5.4.2 of the Raft paper: a leader only commits entries from its own term by
  counting copies, so every new leader first appends an empty no-op entry;
* term, vote and log entries saved to disk (with `fsync`) before replying to any request;
* **Pre-Vote** (from Ongaro's thesis, section 9.6), which we added after a demo showed the problem
  described in section 8;
* **snapshots and log compaction**: every 1,000 applied entries, the state is saved and older log entries are
  deleted. A follower that is too far behind receives the whole snapshot through `InstallSnapshot`.

For snapshots, we take the snapshot on the thread that applies entries. Since that is the only thread that
changes the state, the snapshot is exactly "the state after entry N", and Raft does not have to stop while it
is written. The snapshot file is written before the log is shortened, so a crash in between leaves extra log
entries, never missing ones.

**The controller's state.** Every change goes into the Raft log as a command, and all three controllers
apply the same commands in the same order. The state machine never reads the clock or uses randomness, and
it uses ordered maps, so all three nodes always end up with identical state.

| Command | What it does |
|---|---|
| `RegisterBroker` | Gives the broker a new broker epoch (the Raft index of the command). If the broker was still marked alive, its old process is treated as failed first |
| `BrokerDown` | Marks the broker dead. Partitions it led get the first live ISR member as leader, with epoch + 1 |
| `CreateTopic` | Places replicas round robin over live brokers; the first replica is the leader |
| `AlterIsr` | Changes an ISR, only if sent by the current leader with current epochs and version |
| `ElectPreferred` | Moves leadership back to a partition's first-listed replica once it has been in sync for 10 s |
| `InitProducer` | Returns a new producer id (the Raft index of the command, which is unique forever) |
| `JoinGroup`, `RemoveMembers`, `CommitOffsets` | Consumer group protocol (4.7) |

**No unclean election.** If every in-sync replica of a partition is down, the partition stays offline until
one of them returns. We never promote a replica that is out of date, because that could silently lose
acknowledged records.

**Detecting failures.** The Raft leader tracks heartbeats from brokers and consumers in memory (this is not
replicated). If a broker is silent for 2 seconds, it proposes `BrokerDown` through Raft. A newly elected
controller resets all these timers, so a controller failover never wrongly declares a healthy broker dead.

**Preferred leaders.** Without `ElectPreferred`, leadership gradually ends up on whichever broker survived
or came back first, and stays there. Waiting 10 s before moving it back avoids moving leadership while a
restarted broker is still catching up.

### 4.5 Making sure there are never two leaders

The hardest case is a leader that freezes, gets replaced, and then wakes up. We protect against it in three
independent ways:

1. **Leader epoch on every request.** Produce, fetch and replica-fetch requests carry the sender's view of
   the epoch, and brokers reject older ones (`FENCED_LEADER_EPOCH`). A replaced leader cannot get any
   follower to copy from it, so its HW cannot move and it can never confirm an `acks=all` write. It also
   cannot shrink the ISR to itself, because `AlterIsr` checks the epoch.
2. **Broker lease.** A broker only acts as a leader while its last successful heartbeat was *sent* less than
   2 seconds ago. The controller only declares it dead 2 seconds after it *received* that heartbeat. Because
   sending happens before receiving, the old leader always stops on its own before a new one is chosen. This
   also stops `acks=1` writes and reads, which the epoch check alone does not cover. It only requires that the
   clocks of the two machines run at about the same speed, not that they show the same time, which is why we
   use the monotonic clock for all timeouts.
3. **Broker epoch.** A broker that wakes up after being declared dead gets `STALE_BROKER_EPOCH` on its next
   heartbeat, and has to register again as a new process, coming back as a follower.

The one case where two brokers briefly accept writes is a planned preferred-leader move: for up to one
heartbeat (200 ms) the old leader may not know yet. It still cannot commit anything, because the new leader is
in the ISR it waits for and has stopped fetching from it. Those writes time out and are retried on the new
leader.

### 4.6 Producers

The producer picks a partition with the FNV-1a hash of the key modulo the number of partitions (records
without a key are spread round robin). It collects records per partition into batches of up to 500, waiting
at most 2 ms to fill a batch, and keeps only one request in flight per partition, so a retry can never be
overtaken by a later batch. On errors like `NOT_LEADER` or `FENCED_LEADER_EPOCH` it refreshes its metadata and
retries, for up to 30 seconds.

**Idempotence.** In our first version, retries after a lost reply sometimes stored a batch twice. To fix this:

1. Each producer gets a producer id from the controller.
2. It numbers its records per partition (0, 1, 2, ...), and every retry of a batch carries the same numbers.
3. Each record stores its producer id and sequence number on disk.

Each replica keeps, per producer, its newest "run" of consecutive sequence numbers at consecutive offsets.
When a batch arrives, the leader decides whether it is new (append it), a duplicate (append nothing and answer
with the original offsets), or partly present (append only the missing records). A partly present batch can
happen because replication is limited to 1 MiB per fetch, so a follower can hold only the first part of a
batch when the leader dies.

The key decision was to rebuild this state from the records themselves, on every replica, as they are
appended. That way a follower that becomes leader already knows which batches it has, even ones the old
leader wrote. Keeping this state only in the leader's memory would fail exactly in the case where it is needed
most.

### 4.7 Consumer groups

The controller acts as the group coordinator. We use an eager rebalance protocol: when someone joins, leaves
or times out, every member commits its progress, gives up all its partitions and joins again. When everyone
has rejoined (or the stragglers are removed after 10 s), the group's generation number goes up and partitions
are assigned round robin over the sorted member ids. Because nobody owns anything in between, a partition
never has two owners in the same generation.

A commit is accepted only if it comes from a current member, carries the current generation, and only covers
partitions that member owns. This rejects a "zombie" consumer from an older generation. Committed offsets are
stored in the Raft state, so they are replicated three times and survive restarts.

In our consumer, `poll()` first commits the offsets of the records returned by the previous `poll()` (which the
application has processed by then), and returns at most 500 records. So after a crash, only the records
processed since the last commit are delivered again.

---

## 5. Implementation

### 5.1 Tools and technologies

| Area | What we used |
|---|---|
| Language and build | C++17, CMake (with Ninja) |
| Communication | gRPC and Protocol Buffers |
| Storage | POSIX file calls (`pwrite`, `pread`, `fsync`, `ftruncate`, `rename`), CRC-32 |
| Concurrency | `std::thread`, mutexes, condition variables, atomics |
| Testing | GoogleTest, plus our own fault-injection harness in C++ |
| Deployment | Docker and Docker Compose, GitHub Actions for CI |
| Plots | Our own small SVG chart generator in C++ |

Compared with our proposal, two things changed. We planned shell scripts for fault injection and
Python/matplotlib for plots, but we ended up writing both in C++, so the whole project uses one language and one
build. And we planned NuRaft as a fallback for Raft, but did not need it.

### 5.2 Code structure

The project is about 10,600 lines: around 6,100 for the system itself, 2,800 for the test harness, 1,200 for
unit tests, and 530 for the protocol definition.

| Directory | Contents |
|---|---|
| `src/storage` | Record format, segments and index, recovery, leader-epoch cache, producer (duplicate) state |
| `src/raft` | Raft node (elections, Pre-Vote, replication, commit, snapshots) and its storage on disk |
| `src/controller` | Replicated state machine, controller gRPC service, failure detection, preferred leaders |
| `src/broker` | Partition replica (HW, ISR, fencing, divergence repair, duplicates) and the broker service |
| `src/client` | Producer, group consumer, controller client, metadata cache |
| `src/tools` | `elog-admin`, `elog-producer`, `elog-consumer` |
| `src/harness` | `elog-cluster` (launcher), `elog-demo` (failure demos), `elog-check` (checker), `elog-bench` (benchmarks and plots) |
| `proto/elog.proto` | All messages, services, Raft commands and the snapshot format |

Each broker runs a heartbeat thread (every 200 ms), an ISR thread (every 100 ms), a flush thread (every
second) and one fetcher thread per partition, plus gRPC's request threads. Each partition has its own lock, so
different partitions never block each other. Each controller runs Raft's threads (a timer thread, one thread per
peer, and an applier thread) and a failure-detection thread that runs every 50 ms.

Every important change (elections, fencing, ISR changes, truncations, rebalances, duplicate batches, snapshots)
is printed as a machine-readable line such as
`EVENT ts=... node=controller-1 type=leader_elected topic=orders partition=0 leader=2 epoch=1 ...`.
Our demos read these lines to measure exactly how long each step of a failover took.

We developed on macOS with Apple clang. The code also builds without warnings with GCC 13 on Ubuntu 24.04 (in
Docker and in CI), and passes a syntax check with GCC 15.

---

## 6. How we tested it

We tested at three levels, because most bugs in distributed systems only show up when things fail at the wrong
moment, which ordinary unit tests do not create.

### 6.1 Unit and integration tests

There are 28 GoogleTest cases. The full suite passes and takes about 33 seconds on our laptop, and the newer
Raft and idempotence tests passed 20 repeated runs.

* **Storage (12):** CRC test vector, record encoding (including producer fields), segment rolling, index
  recovery, torn tail, corrupt record, truncation, follower append validation, every duplicate-detection case,
  and producer state after restart, truncation and replication.
* **Controller state machine (9):** replica placement, epoch bump on failover, no unclean election, restart
  fencing, AlterIsr validation, preferred-leader election, exclusive ownership in rebalances, determinism across
  replicas, and snapshot/restore.
* **Raft (4):** one leader is elected and replication works, catching up a follower through a snapshot, a
  restarting node must not disturb the leader (this test fails 3 out of 3 times with Pre-Vote turned off), and no
  progress without a majority.
* **In-process cluster (3):** three controllers and three brokers inside one test program: producing across a
  leader kill with every confirmed record checked at its offset, a retried batch answered with its original
  offsets by a new leader, and a consumer group rebalance with resume from committed offsets.

### 6.2 The checker

After every demo, the checker compares three things: the producers' logs of confirmed records, a dump of what is
actually stored, and the consumers' logs of what they processed. It verifies that:

* every confirmed record is in the log at exactly the partition and offset it was confirmed with;
* for every producer and key, records appear in the order they were sent;
* no record appears twice in the log;
* every confirmed record was processed by some consumer;
* there are no gaps in the offsets the consumers processed;
* no partition had two owners in the same consumer generation.

### 6.3 Fault-injection demonstrations

Every demo starts a fresh cluster of 3 controllers and 3 brokers as separate processes, runs real producers and
consumers (`acks=all`, replication factor 3, min ISR 2), causes a failure, and then runs the checker. We used
`SIGKILL` for crashes and `SIGSTOP`/`SIGCONT` to freeze and resume a process. Results are in section 7.

### 6.4 CI and Docker

On every push, GitHub Actions builds the project on Ubuntu, runs the tests, and runs two of the demos (leader
failure and full cluster restart). The same cluster also runs in Docker Compose. There, killing the leader's
container led to a new leader at epoch 1, writes continued, and the restarted container rejoined the ISR.

---

## 7. Results

### 7.1 Fault-injection demonstrations

| Demo | What we did | What happened | Checker result |
|---|---|---|---|
| Leader failure (kill) | `SIGKILL` the leader of `orders-0` while producing 5,000 records/s | Broker 2 became leader at epoch 1. A produce with the old epoch was rejected (`FENCED_LEADER_EPOCH`). The restarted broker rejoined as a follower, was added back to the ISR, and later got its leadership back. Recovery took 1.98 s (detection 1,878 ms, election 14 ms, catch-up 90 ms) | 75,001 confirmed = 75,001 in the log; nothing missing, at a wrong offset, out of order, duplicated or unread |
| Leader failure (pause) | `SIGSTOP` the leader for 5 s, then `SIGCONT` | Its lease ran out while it was frozen. When it woke up it was fenced, registered again, and became a follower. Recovery took 2.56 s | 75,001 confirmed = 75,001 in the log; nothing lost |
| Consumer restart | `SIGKILL` a consumer in the middle of reading, then restart it | Every partition resumed exactly at its committed offset (7,488 / 6,234 / 9,486). 3,084 records were delivered again (processed after the last commit), none were skipped. The first record arrived 4.75 s after the restart, because the old member's 6 s session had to expire first | 60,000 confirmed, none lost, no gaps |
| Rebalancing | c1 joins, c2 joins, c3 joins, c2 leaves, c3 crashes | 5 generations. Rebalances took 98 and 707 ms when members joined, 125 ms when one left, and 520 ms after the crash was detected (3.4 s after the kill, which is 4 s after its last heartbeat). Every partition had exactly one owner per generation | 90,001 confirmed, none lost, no gaps, no ownership conflicts, 1,275 delivered again |
| Controller failover | `SIGKILL` the Raft leader (with snapshots every 20 entries) | A new controller leader took over in 526 ms. No broker lost its lease, and about 2,500 records were confirmed in every 500 ms window during the election. The restarted node caught up through `InstallSnapshot`, and thanks to Pre-Vote the term and leader did not change | 70,001 confirmed = 70,001 in the log |
| Full cluster restart | `SIGKILL` all 3 controllers and all 3 brokers at once, then restart them | Brokers registered after 0.53 s and every partition was fully in sync after 1.39 s. All 50,000 records written before the crash were readable at the same offsets, and the committed offsets (8,816 / 8,515 / 8,513) were unchanged, with the consumer resuming exactly there. Right after the restart one broker led every partition; 11.1 to 11.4 s later, two leaderships moved back to their preferred brokers while new writes ran at 5,000 records/s with no failures | 125,001 confirmed (2 producers) = 125,001 in the log, none lost, no gaps, 2,343 delivered again |

In all six runs, the number of records in the log was exactly the number that had been confirmed. Before we
added idempotent producers, the leader-kill demo ended with 75,008 records in the log for 75,001 confirmed.

### 7.2 Performance

**Setup.** All measurements were done on one 8-core laptop with 8 GB of RAM, which ran all six servers and the
client at the same time. Records had 100-byte values and 1,000 different keys. Each configuration ran on a fresh
cluster, three times, and we report the median.

![Throughput](results/bench/throughput.svg)
*Figure 3: throughput results.*

| Experiment | Result |
|---|---|
| Number of partitions (RF 3, `acks=all`, batch 500) | 1 → 492k records/s; 2 → 664k; 3 → 692k; 6 → 746k; 12 → 713k. It levels off around 0.7 million records/s (about 70 MB/s), because the laptop's CPU is the limit |
| Replication factor (6 partitions) | RF 1: 1.14M; RF 2: 0.85M; RF 3: 0.70M records/s. Every extra copy costs CPU on the same machine |
| `acks=1` vs `acks=all` | 0.76M vs about 0.70M, nearly the same here, again because the CPU is the bottleneck rather than waiting |
| Idempotence off | 0.74M records/s, compared with 0.70 to 0.85M with it on. The duplicate check costs too little to measure |
| Batch size | 1 → 3.7k; 10 → 37k; 100 → 278k; 500 → 567k; 2,000 → 1.0M records/s. With small batches, the cost per request dominates |
| Record size | 100 B: 85 MB/s; 1 KB: 154 MB/s; 10 KB (batch 50): 238 MB/s |
| One consumer reading 6 partitions | 1.41M records/s |
| `fsync` after every write | 0.67M records/s (misleading, see below) |

Our first run of these benchmarks was not usable. The same configuration gave 729k and 169k records/s in one
session. It turned out the laptop was swapping memory to disk, because Docker was running and one cluster had
been reused for the whole run and had collected about 60 topics. We changed the benchmark to use a fresh cluster
for every configuration and ran it again with Docker stopped. As a sanity check, the same configuration (6
partitions, RF 3, batch 500) appears in four of the experiments and measured between 567k and 847k.

![Recovery](results/bench/recovery.svg)
*Figure 4: leader failover recovery time.*

**Recovery time** is measured from killing the leader to the first confirmed write on the new leader, as the
median of 3 trials:

| Broker session timeout | Detection | Election | Catch-up | Total |
|---|---:|---:|---:|---:|
| 1,000 ms | 878 ms | 16 ms | 81 ms | 0.97 s |
| 2,000 ms | 1,940 ms | 140 ms | 47 ms | 2.13 s |
| 4,000 ms | 3,997 ms | 28 ms | 55 ms | 4.07 s |

Detection is almost the whole recovery time. The election is just a Raft commit plus at most one broker
heartbeat (200 ms), and catch-up is the followers' first fetch from the new leader. So the session timeout is the
main setting: a shorter timeout means faster failover, but also more false alarms when a broker is just slow.

**Things to keep in mind about these numbers:**

* Everything ran on one machine, so the throughput is limited by the CPU and the network costs nothing.
* Results varied by about ±20% between runs.
* Latency percentiles from the unthrottled producer mostly measure time spent waiting in the client's queue.
* On macOS, `fsync` does not flush the drive's own cache, so `--fsync=each` looked almost free. It would cost
  much more on Linux.

---

## 8. Problems we ran into and how we fixed them

Most of these were found by the demos and the checker, not by the unit tests.

1. **A restarted broker was declared dead straight away.** When a broker restarted quickly, the controller still
   had the old process's last heartbeat time. As soon as the new registration was committed, the broker looked as
   if it had been silent for a long time, and it was declared dead again. We fixed it by refreshing that time
   before proposing the registration.
2. **Producers hung for 6 seconds on a frozen leader.** A request sent to a `SIGSTOP`ped leader waited for the
   full RPC deadline before trying the new leader. We reduced the request timeout from 6 s to 2 s. The broker
   gives up 250 ms before the producer does, so a slow commit comes back as a clear `REQUEST_TIMED_OUT` instead
   of a lost request.
3. **A crashed consumer re-read 13,000 records.** `poll()` returned everything that had been fetched, so a lot
   of processed but uncommitted records piled up. Limiting `poll()` to 500 records brought this down to about
   1,600 in the same test.
4. **Leadership piled up on one broker.** After the full restart demo, one broker led every partition and kept
   doing so. This is why we added preferred-leader election.
5. **Retries created duplicates.** Before idempotence, the leader-kill demo left 75,008 records for 75,001
   confirmed. The logs of the newer version show where these retries come from: the killed broker was also a
   follower of the other partitions, so their high watermark stopped until it was removed from the ISR (about
   1.9 s). Produce requests there timed out even though the records were already in the log, and the producer
   sent them again. Now those retries are recognised and answered with the original offsets.
6. **A partly copied batch was rejected after failover.** Our first duplicate check treated a retried batch that
   was only partly present on the new leader as "out of order". A unit test caught this, and now the leader
   appends only the missing records.
7. **A restarting controller replaced a healthy Raft leader.** In the controller-failover demo, the restarted
   node's election timer fired before the leader's heartbeats reached it, so it started an election with a
   higher term. The term went from 2 to 4 and the leader changed for no reason. We added Pre-Vote, and wrote a
   test that restarts a follower three times and requires the same leader and term. Without Pre-Vote it fails
   every time.
8. **Our first benchmark results were wrong** because the laptop was swapping (section 7.2).

---

## 9. What the system guarantees

* **No loss of confirmed data.** A record confirmed with `acks=all` is on every in-sync replica (at least 2)
  and survives as long as one in-sync replica holding it survives. We never elect an out-of-date replica.
* **No duplicates from producer retries.** With idempotent producers (the default), retries never store a
  record twice, even across a leader failover, within one producer session.
* **Ordering.** Records are in a fixed order within a partition, and therefore per key. There is no order
  across partitions.
* **At-least-once delivery to consumers.** Offsets are committed after processing, so a crash causes some
  records to be delivered again, but never skipped.
* **One owner.** After a failure there are never two active leaders for a partition, because the old leader's
  lease has expired before it is replaced. During a planned preferred-leader move, the old leader may accept
  writes for up to 200 ms but cannot commit them. Each partition has at most one consumer per generation.
* **Controller availability.** The ownership service keeps working with 1 of its 3 nodes down.

---

## 10. Limitations and known issues

**Not implemented:**

* No deletion of old data (retention) on brokers, so partition logs grow forever. The controller's Raft log is
  compacted with snapshots.
* No compression of batches.
* No transactions, so there is no exactly-once processing. A producer that restarts gets a new id, so data it
  sends again becomes new records.
* The set of controllers is fixed at startup (no Raft membership changes).
* Partition counts cannot be changed, and replicas cannot be moved to new brokers. A new broker only receives
  partitions of topics created after it joined.
* Only eager rebalancing, which pauses the whole group for 0.1 to 0.7 s on every membership change.
* No authentication, authorisation or encryption.
* All measurements are from one machine.

**Known issues we are aware of:**

* **No size check when writing.** Records larger than 16 MiB are rejected by the reading code but accepted by
  the writing code. We tried a 17 MB record with `acks=1`: the leader confirmed it, but the followers could never
  copy it, so the high watermark stayed at 0, consumers could not read anything after it, and the ISR kept
  changing. When the leader restarted, recovery treated the record as corrupt and removed it along with the
  records after it, including records that had been confirmed. The fix is to check the size when producing and
  return an error, like Kafka's `RECORD_TOO_LARGE`.
* **No "check quorum" in Raft.** A controller leader that loses contact with the other two does not step down by
  itself. Since broker heartbeats do not go through Raft, it could keep renewing leases for brokers that can still
  reach it. Our demos only test crashes and pauses, not network partitions between controllers. `acks=all` data is
  still protected by the epoch checks, but the fix is for a leader to step down if it has not heard from a
  majority within an election timeout.
* **Metadata reads are not linearizable.** They are answered from the leader's local state without confirming
  leadership first. This is harmless for correctness, because brokers check epochs on every request.
* **Alive is not the same as healthy.** A leader that is slow but still sending heartbeats keeps its leadership,
  and a consumer whose processing gets stuck keeps its partitions, because its heartbeats come from a separate
  thread. Kafka handles the second case with `max.poll.interval.ms`.
* **Wasted controller entries on idle partitions.** When a broker dies and no new data is being written, the
  leaders of partitions where it was a follower keep asking the controller to add it back to the ISR for up to
  3 seconds. Each request is rejected, but each one is still a Raft entry.
* **One thread per partition.** Each broker has a fetcher thread per partition and each producer a sender thread
  per partition, which would not scale to thousands of partitions.

---

## 11. Future work

In order of priority:

1. Add the size check on produce (it is a small change, and the issue can freeze a partition).
2. Add check-quorum to Raft.
3. Run the benchmarks with brokers on separate machines (for example RCE virtual machines, as we mentioned in the
   proposal), and measure `fsync` on Linux.
4. Add log retention by deleting whole old segments. The segment layout already makes this easy.
5. Allow several requests in flight per partition with idempotence, by having the broker reject gaps in sequence
   numbers, to improve throughput.
6. Cooperative rebalancing and static group membership, so restarts do not pause the whole group.
7. Use a few fetcher threads that each handle many partitions.
8. Transactions, compression, Raft membership changes, partition reassignment and security.

---

## 12. What we learned

The biggest lesson for us was that you cannot just claim a distributed system is correct. Several of our bugs
only appeared when we killed or froze processes at the right moment, and we would not have found them by
reading the code or from unit tests. Having a checker that compares every confirmed record with the log was
what made the demos useful, because it gave a clear pass or fail.

We also learned that the textbook version of an algorithm is not always enough in practice. Our Raft followed
the paper, but the controller-failover demo showed that a restarting node could disrupt a healthy leader,
which is why real implementations add Pre-Vote.

The idempotent producer taught us that anything which has to survive a leader change must live in the
replicated data, not in one machine's memory. And the benchmark problems taught us to be careful with
measurements: to isolate runs, repeat them, and say clearly what the numbers do and do not show.

Finally, small details mattered a lot for availability. With a 6-second request timeout, producers kept
waiting on a frozen leader long after a new leader was ready. And gRPC's default reconnect backoff (which can
grow to 2 minutes) would have hidden a restarted node from its peers, so we capped it at 500 ms.

---

## 13. How to run it

Requirements: CMake 3.16 or newer, a C++17 compiler, and gRPC for C++. On Ubuntu 24.04:
`apt install build-essential cmake ninja-build pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc`.

```sh
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
./build/elog_tests                                   # 28 tests

./build/elog-cluster start --fresh                   # 3 controllers + 3 brokers
./build/elog-admin create-topic orders --partitions=3 --rf=3
./build/elog-producer --topic=orders --count=100000 --ack-log=acks.csv
./build/elog-consumer --group=g1 --topics=orders --id=c1 --log=consumed.csv --idle-exit-ms=2000
./build/elog-admin describe orders                   # leader, epoch and ISR of each partition
./build/elog-cluster kill broker 2                   # or pause / resume / restart
./build/elog-cluster stop

./build/elog-demo all                                # all six demos, each with the checker
./build/elog-bench throughput                        # results/bench/throughput.json and .svg
./build/elog-bench recovery                          # results/bench/recovery.json and .svg
```

To run in Docker:

```sh
docker compose -f docker/docker-compose.yml up -d --build
```

Our slides are in `presentation.pptx` (also as `presentation.pdf`).

---

## References

1. J. Kreps, N. Narkhede, J. Rao. *Kafka: a Distributed Messaging System for Log Processing.* NetDB, 2011.
2. D. Ongaro, J. Ousterhout. *In Search of an Understandable Consensus Algorithm.* USENIX ATC, 2014.
3. D. Ongaro. *Consensus: Bridging Theory and Practice.* PhD thesis, Stanford University, 2014 (section 9.6,
   Pre-Vote).
4. Apache Kafka, KIP-101: *Alter Replication Protocol to use Leader Epoch rather than High Watermark for
   Truncation*, and KIP-279: *Fix log divergence between leader and follower after fast leader fail over*.
5. Apache Kafka, KIP-98: *Exactly Once Delivery and Transactional Messaging* (idempotent producer).
6. Apache Kafka, KIP-500: *Replace ZooKeeper with a Self-Managed Metadata Quorum* (KRaft).
7. Apache Kafka documentation: replication, consumer groups and producer configuration.
8. gRPC and Protocol Buffers documentation.
9. M. Kleppmann. *Designing Data-Intensive Applications.* O'Reilly, 2017 (chapters 5, 8, 9 and 11).

---

## Appendix A: Default settings

| Setting | Default |
|---|---|
| Broker heartbeat / session timeout (lease) | 200 ms / 2,000 ms |
| Follower removed from ISR after | 3,000 ms without catching up |
| Flush (`fsync`) interval | 1,000 ms |
| Segment size / index interval | 64 MiB / 4 KiB |
| Replica fetch wait / maximum size | 500 ms / 1 MiB |
| Raft election timeout / heartbeat | 400–800 ms (random) / 80 ms |
| Raft snapshot every / entries kept | 1,000 / 100 entries |
| Preferred-leader delay | 10 s |
| Group rebalance timeout | 10 s |
| Producer batch / linger / request timeout / delivery timeout | 500 records / 2 ms / 2,000 ms / 30 s |
| Consumer session timeout / records per poll / auto-commit interval | 6,000 ms / 500 / 1,000 ms |
| min.insync.replicas | min(2, replication factor) |

## Appendix B: Main error codes

| Code | Meaning |
|---|---|
| `NOT_LEADER` | This broker is not the leader of the partition |
| `NOT_CONTROLLER` | This controller is not the Raft leader (the reply includes the leader's address) |
| `FENCED_LEADER_EPOCH` | The request has an older epoch than the broker |
| `UNKNOWN_LEADER_EPOCH` | The request has a newer epoch than the broker (the broker has not heard yet) |
| `BROKER_FENCED` | The broker's lease has expired, so it will not act as leader |
| `STALE_BROKER_EPOCH` | The broker was declared dead and must register again |
| `NOT_ENOUGH_REPLICAS` | The ISR is smaller than min.insync.replicas, so an `acks=all` write is refused |
| `REQUEST_TIMED_OUT` | The high watermark did not pass the batch in time |
| `REBALANCE_IN_PROGRESS`, `ILLEGAL_GENERATION`, `UNKNOWN_MEMBER_ID` | Consumer group errors |
| `DUPLICATE_SEQUENCE`, `OUT_OF_ORDER_SEQUENCE` | Idempotent producer errors |

## Appendix C: Repository layout

```
proto/elog.proto      wire protocol: Broker, Controller and Raft services, Raft commands
src/storage/          segments, sparse index, recovery, leader-epoch cache, producer state
src/broker/           partition replica and broker service
src/raft/             Raft node and its storage
src/controller/       replicated state machine, controller service, failure detection
src/client/           producer, group consumer, controller client, metadata cache
src/tools/            elog-admin, elog-producer, elog-consumer
src/harness/          elog-cluster, elog-demo, elog-check, elog-bench
tests/                GoogleTest suites
docker/               Dockerfile and docker-compose.yml
.github/workflows/    CI
REPORT.md             this report
presentation.pptx     slides (also as presentation.pdf)
results/              demo summaries and benchmark results
```
