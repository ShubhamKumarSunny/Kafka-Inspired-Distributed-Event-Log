# Kafka-Inspired Distributed Event Log

DS course project #28 — Rajai Tarun Kanaiyalal (2025201034), Shubham Kumar Sunny (2025201025).

A distributed event log in **C++17 + gRPC**. Everything is C++: the system, the tests, and the test harness
(cluster launcher, fault-injection demos, correctness checker, benchmarks, SVG plots).

* **Brokers:** store topics as partitioned, append-only, CRC-checked segment
  logs with an offset index.
* **Replication:** each partition has a leader and followers, and a
  **commit watermark** (high watermark) limits what consumers can read.
* **Ownership service:** a 3-node **Raft** service elects partition leaders,
  numbers them with **epochs** and fences stale ones, so a partition never has
  two active owners. Once a failed broker is back in sync, leadership returns
  to its preferred replica, so load stays spread over the brokers.
* **Consumer groups:** partition assignment, rebalancing, and durable
  committed offsets.

Design and guarantees: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) (diagram: `docs/architecture.html`).
Draft report with all results: [docs/REPORT.md](docs/REPORT.md).

## Build

Needs CMake ≥ 3.16, a C++17 compiler and gRPC C++ (with protobuf).

```sh
# gRPC from a source build in ~/opt/grpc (or Homebrew / apt libgrpc++-dev)
cmake -S . -B build -G Ninja -DCMAKE_PREFIX_PATH=$HOME/opt/grpc -DCMAKE_BUILD_TYPE=Release
cmake --build build -j 8
./build/elog_tests                    # 21 unit + integration tests (GoogleTest); or: ctest --test-dir build
```

`-DELOG_BUILD_TESTS=OFF` skips the tests and the GoogleTest download. On Ubuntu 24.04 the packaged gRPC works:
`apt install build-essential cmake ninja-build pkg-config libgrpc++-dev libprotobuf-dev protobuf-compiler
protobuf-compiler-grpc` (this is what CI and the Docker image use).

## Run a cluster

```sh
./build/elog-cluster start --fresh            # 3 controllers (7001-7003) + 3 brokers (9001-9003)
./build/elog-admin create-topic orders --partitions=3 --rf=3
./build/elog-admin describe orders             # leader, epoch, ISR per partition
./build/elog-producer --topic=orders --count=100000 --ack-log=acks.csv
./build/elog-consumer --group=g1 --topics=orders --id=c1 --log=consumed.csv --idle-exit-ms=2000
./build/elog-admin describe-group g1           # generation, assignment, committed offsets
./build/elog-admin broker-logs                 # LEO / HW / epoch cache of every replica
./build/elog-cluster kill broker 2            # or: pause / resume / restart
./build/elog-cluster stop
```

Logs and data go to `run/cluster/{logs,data}`. Every process writes
machine-readable `EVENT ts=... type=...` lines (leader elections, fencing, ISR
changes, rebalances), which the demos use for timing.

## Demonstrations

Each demo starts a fresh cluster, injects the fault, then runs the checker
(`src/harness/check.cc`, also standalone as `elog-check`). The checker compares
every acknowledged record with the log contents (it must be at its acknowledged
offset) and with what the consumers processed: no loss, no gaps, per-key order
for each producer, and one owner per partition per generation. Output goes to
`results/<demo>/`.

Run them all with `./build/elog-demo all`. Ctrl-C during a demo kills every process it started.

| Script | What happens | Shows |
|---|---|---|
| `elog-demo leader-failure --mode=kill` | SIGKILL the leader of a partition during a produce run, restart it later | new leader from the ISR with a higher epoch; old epoch rejected; old leader returns as a follower; no acknowledged record lost; recovery time split into detection / election / catch-up |
| `elog-demo leader-failure --mode=pause` | SIGSTOP the leader (alive but frozen), SIGCONT later | the frozen leader's lease expires; on waking it is fenced (`STALE_BROKER_EPOCH`) and rejoins as a follower |
| `elog-demo consumer-restart` | SIGKILL a consumer mid-stream, restart it | resumes every partition exactly at its committed offset; records after it are re-delivered, none skipped |
| `elog-demo rebalance` | consumers join, leave (SIGTERM) and crash (SIGKILL) | each generation has exactly one owner per partition; reading resumes from committed offsets |
| `elog-demo controller-failover` | SIGKILL the Raft leader of the ownership service | new controller in ≈0.5 s; brokers keep their leases; produce traffic does not stop |
| `elog-demo cluster-restart` | SIGKILL all 3 controllers and all 3 brokers at once, restart everything | every acknowledged record readable at the same offset; committed offsets unchanged and the consumer resumes exactly there; new writes succeed; leaders return to their preferred replicas while writes are running |

## Docker Compose

The same cluster as containers (Ubuntu 24.04, packaged gRPC):

```sh
C=--controllers=controller1:7001,controller2:7001,controller3:7001
docker compose -f docker/docker-compose.yml up -d --build
docker compose -f docker/docker-compose.yml run --rm tools elog-admin $C create-topic orders --partitions=3 --rf=3
docker compose -f docker/docker-compose.yml run --rm tools elog-producer $C --topic=orders --count=50000
docker compose -f docker/docker-compose.yml run --rm tools elog-consumer $C --group=g1 --topics=orders --id=c1 --idle-exit-ms=2000
docker compose -f docker/docker-compose.yml kill broker1     # fault injection; `start broker1` brings it back
docker compose -f docker/docker-compose.yml run --rm tools elog-admin $C describe orders
docker compose -f docker/docker-compose.yml down -v
```

## Benchmarks

```sh
./build/elog-bench throughput           # partitions, RF (+acks=1), batch size, record size, fsync, consumer
./build/elog-bench recovery             # leader-kill recovery vs broker session timeout
./build/elog-bench plot                 # redraw results/bench/*.svg from the JSON (the runs above also do this)
```

### Results so far (one MacBook, all 6 processes + client on 8 cores)

| Configuration (100-byte records unless stated) | records/s | MB/s |
|---|---:|---:|
| 1 partition, RF=3, acks=all, batch 500 | 481k | 48 |
| 12 partitions, RF=3, acks=all | 721k | 72 |
| 6 partitions, RF=1 / RF=2 / RF=3 (acks=all) | 1.76M / 1.07M / 0.86M | 176 / 107 / 86 |
| 6 partitions, RF=3, batch 1 / 10 / 100 / 2000 | 4.6k / 39k / 239k / 868k | |
| 6 partitions, RF=3, 1 KB records | 161k | 161 |
| one consumer, 6 partitions | 495k | |

Leader-failover recovery (median of 3 SIGKILL trials at 5,000 rec/s): 1.12 s / 2.03 s / 4.05 s for a broker
session timeout of 1 s / 2 s / 4 s. Detection is almost all of it. Election (Raft commit + the new leader learning
its role) takes 10–200 ms, and catch-up to the first committed write takes 10–90 ms.
Plots: `results/bench/throughput.svg`, `results/bench/recovery.svg`.

Caveats:

* Everything shares one machine. Followers compete with the leader for CPU, which is why `acks=1` is no faster than `acks=all` here.
* Run-to-run variation is about ±20% (6 partitions/RF=3 measured 0.60–0.86M across sweeps).
* Latency percentiles come from an unthrottled producer with a 200k-record queue, so they are dominated by client-side queueing.
* macOS `fsync` does not flush the drive cache, so `--fsync=each` costs almost nothing here. It needs re-measuring on Linux / the RCE machines.

## Layout

```
proto/elog.proto          wire protocol (Broker, Controller, Raft services; controller commands)
src/storage/              segments, sparse index, recovery, leader-epoch cache
src/raft/                 Raft node + durable log
src/controller/           replicated state machine, controller gRPC service, liveness
src/broker/               partition replica logic (HW, ISR, fencing, fetch), broker service
src/client/               producer, consumer (groups), controller client, metadata cache
src/tools/                elog-admin, elog-producer, elog-consumer
src/harness/              elog-cluster, elog-demo, elog-check, elog-bench (+ JSON, SVG plots)
tests/                    GoogleTest: storage, state machine, Raft, in-process cluster
docker/                   Dockerfile + docker-compose (3 controllers + 3 brokers)
.github/workflows/        CI: Ubuntu build, unit tests, checker, one fault-injection demo
```
