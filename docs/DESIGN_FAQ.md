# Design FAQ

The decisions behind the design, the alternatives considered, and what each one costs. Section numbers
(§) refer to [ARCHITECTURE.md](ARCHITECTURE.md).

## Replication

**Why a separate Raft controller instead of running Raft for every partition?**
Partition data takes the hot path; metadata changes rarely. Kafka's KRaft and many other systems make the
same split: a small consensus group owns metadata (who leads, which replicas are in sync) and the data path
uses cheaper primary/backup replication. With an ISR, a partition with replication factor *f + 1* can lose
*f* replicas without losing acknowledged data, while a majority quorum needs *2f + 1* copies for the same.
Consensus is still needed for *who* the leader is. That decision is made once per failover, not once per
record.

**Why is the commit point "HW = min LEO over the ISR" rather than a majority?**
Because the ISR can shrink. A follower that falls behind for `replica_lag_ms` is removed through the
controller, and from then on the HW stops waiting for it. So latency is bounded by the slowest *healthy*
replica, and `min.insync.replicas` (2 of 3) sets the floor below which `acks=all` writes are refused rather
than weakly replicated. The cost is that a write's latency follows the slowest in-sync replica, where a
majority quorum would follow the median one.

**Why pull-based replication?**
The follower controls its own pace and batch size, and replication reuses the read path consumers already
use. The leader keeps no per-follower send queues. Each fetch also *reports* the follower's log end offset,
which is exactly what the leader needs to advance the HW. Long-polling keeps the latency close to push: a
fetch waits on a condition variable until new data arrives.

**A new leader may lack records the old leader appended. Why truncate by leader epoch instead of by HW?**
HW-based truncation is unsafe: followers learn the HW one round trip late, so a follower can truncate
committed data, or keep a divergent tail (Kafka's KIP-101 problem). With the leader-epoch cache, the
follower asks "where does epoch *e* end in your log?" and cuts exactly at the point where the logs diverge.
Committed records are never cut: they are on every ISR member, and the new leader was one of them.

**Why no unclean leader election?**
It trades data loss for availability. If every in-sync replica is down, the partition stays offline until
one returns, rather than electing an out-of-sync replica and silently dropping acknowledged records. That
makes the system CP for each partition. Kafka makes this a configuration flag.

## Fencing

**How do you guarantee there are never two leaders?**
There are three independent fences (§4):

1. **Leader epoch.** Every leadership change gets a new epoch through Raft, and every request carries the
   sender's epoch. A deposed leader cannot get anyone to replicate from it and cannot shrink the ISR, so it
   can never advance its HW, and its `acks=all` writes are never acknowledged.
2. **Broker lease.** A broker serves as leader only while its last *sent* heartbeat is younger than the
   session timeout. The controller declares it dead only a session timeout after it *received* that
   heartbeat, so the lease always runs out first. Even `acks=1` writes and reads stop on a frozen leader.
   This needs clocks that tick at similar *rates* (monotonic clocks); it does not need synchronised clocks.
3. **Broker epoch.** A broker that wakes up after being declared dead (GC pause, SIGSTOP) is told
   `STALE_BROKER_EPOCH` and must re-register as a new incarnation, coming back as a follower.

The `leader-failure --mode=pause` demo freezes a leader with SIGSTOP to exercise exactly this.

**What about preferred-leader moves, where the old leader is healthy?**
For up to one heartbeat (200 ms) the old leader may still accept writes. It cannot *commit* them: the new
leader is in the ISR it waits for, and has stopped fetching from it. Those writes time out or get
`NOT_LEADER`, the producer retries them on the new leader (idempotence prevents duplicates), and the old
leader truncates its tail when it becomes a follower.

## Producers

**How does idempotence survive a leader failover?**
The dedup state is not kept in memory beside the log. It is *derived from the log*. Every record carries
`(producer id, sequence)`, and every replica, leader or follower, updates "the newest contiguous run of
sequences per producer" as it appends. A follower that becomes leader therefore already knows which
sequences it holds. The case this covers: the old leader appended a batch, the follower copied it, the
acknowledgement was lost, and the leader died. The producer's retry reaches the new leader, which answers
with the original offsets.

**Why only one request in flight per partition?**
It makes ordering and dedup simple: a retry is always of the newest batch, so it lies in the newest run.
Kafka allows up to 5 in flight with idempotence by validating that sequences arrive in order (rejecting
gaps); that would be the next step for throughput.

**Is this exactly-once?**
For *writes*, within one producer session: yes, there are no duplicates from retries. For *processing*, no.
A consumer that crashes re-processes records since its last commit, and a producer that restarts gets a new
id. Exactly-once processing needs transactions: offsets and outputs committed atomically.

## Consumer groups

**Why eager (stop-the-world) rebalancing?**
It is the simplest protocol in which "one owner per partition per generation" holds by construction: every
member gives up everything before anyone gets anything. The cost is a pause on every membership change
(≈0.1–0.7 s in the demos). Kafka's cooperative rebalancing moves only the partitions that change hands.

**Why store committed offsets in the Raft state machine instead of a topic like `__consumer_offsets`?**
Simplicity and strong consistency: commits are linearizable and fenced by generation in the same state
machine. The cost is that every commit is a Raft write. Raft snapshots keep the log bounded, and each consumer
commits all its partitions in one entry per commit interval. At Kafka's scale, offsets live in a compacted internal
topic, sharded by group.

## The controller (Raft)

**Why Pre-Vote?**
A node that restarts, or is briefly cut off, can time out before the leader's heartbeats reach it. Plain
Raft then has it start an election with a higher term, which forces the healthy leader to step down. The
controller-failover demo showed exactly that: term 2 → 4 and a new leader, for no reason. With Pre-Vote
the node first asks "would you vote for me?" without raising its term, and peers that still hear from a
leader say no. The regression test fails 3/3 without it.

**How do snapshots stay consistent without stopping Raft?**
Only the applier thread modifies the state machine, so when it takes a snapshot right after applying
entry *N*, the state is exactly "after *N*". Raft keeps replicating meanwhile. The snapshot is written
atomically *before* the log is rewritten without the entries before it, so a crash leaves extra entries,
never missing ones. Snapshots only ever contain applied, and therefore committed, entries.

**Known gap: reads.**
Metadata reads are served from the Raft leader's applied state without a ReadIndex/lease round. A
partitioned ex-leader could answer with stale metadata for about one election timeout. This is harmless
here, because brokers check epochs on every request, but it would matter for a linearizable read API.

## Storage

**Why `fsync` once a second by default?**
Like Kafka, durability comes primarily from replication: an acknowledged write is on at least 2 machines.
Killing a process loses nothing either way (the data is in the page cache); only a simultaneous power
failure of the in-sync replicas would. `--fsync=each` exists for single-node durability.

**Why a sparse index?**
One entry per 4 KiB keeps the index tiny (it fits in memory) and bounds a lookup to a binary search plus a
scan of at most ~4 KiB.

## Testing

**How do you know it works?**
* **Unit tests** for each rule: dedup, divergence, ISR validation, election safety, snapshots.
* **An in-process cluster test** that kills leaders.
* **Six fault-injection demos** run against real processes. Each ends with a checker that compares every
  acknowledged record with the log (it must be at its acknowledged offset) and with consumer output: no
  loss, no gaps, per-key order, one owner per generation, and now no duplicates.

Every real bug in this project was found that way: [README → Problems the tests and demos
caught](../README.md#problems-the-tests-and-demos-caught).
