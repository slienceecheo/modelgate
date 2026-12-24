# Multi-replica demo · 2026-12-24

The control plane's claims — a broadcast reaches every replica, a lost broadcast is caught by the reconciler,
counters are per replica — are easy to test in isolation and had never been exercised together with two real
processes. This is the record of doing that, on one machine.

## Setup

| | |
| --- | --- |
| Replicas | two JVMs of `modelgate-boot-0.1.0-SNAPSHOT.jar`, profile `cluster`, ports 18081 / 18082 |
| Database | one H2 TCP server on 9092, `jdbc:h2:tcp://127.0.0.1:9092/modelgate` — a shared `config_version` table |
| Redis | `redis:7-alpine` in Docker, port 6379 — the `gateway:config` pub/sub channel |
| Upstream | `scripts/loadtest/StubUpstream.java` on 19999 |

Profile `cluster` is in `modelgate-boot/src/main/resources/application-cluster.yml`. Reproduce with
`scripts/run-cluster-demo.ps1`.

## 1. Broadcast: a publish on A reaches B

```
before:  18081 -> {"version":0,"latestInDatabase":0}
         18082 -> {"version":0,"latestInDatabase":0}
POST /admin/api/versions  (on 18081)  -> 201 {"appliedVersion":1}
2s later: 18081 -> {"version":1,"latestInDatabase":1}
          18082 -> {"version":1,"latestInDatabase":1}
```

The two replicas' logs agree to the millisecond, on the same `ioEventLoop` thread that the Redis subscription
runs on:

```
A  14:31:56.098  ConfigSubscriber : applied config version 1: 1 services
B  14:31:56.100  ConfigSubscriber : applied config version 1: 1 services
```

Two seconds is inside the five-second reconciler interval, so this was the broadcast, not the safety net.

## 2. The reconciler catches a broadcast that never arrives

Redis was stopped (`docker stop mg-redis-cluster`), then a version was published on A:

```
POST /admin/api/versions  (on 18081, Redis down)  -> 201 {"appliedVersion":2}
```

The broadcast cannot work — there is no Redis. B still converged, via the reconciler:

```
14:32:21.548  ConfigReconciler : config reconciler: database at 2, replica at 1 — reloading
```

on the `parallel-1` thread (the reconciler's `Flux.interval` scheduler), not the Redis subscriber. After
twelve seconds both replicas reported `{"version":2,"latestInDatabase":2}`.

## 3. Counters are per replica

Three requests sent to A only:

| replica | requestCount | errorCount |
| --- | ---: | ---: |
| A (18081) | 3 | 0 |
| B (18082) | 0 | 0 |

Each replica keeps its own meters — the overview page is a view of one process, not of the cluster. That is
the behaviour the code was written for (per-process `MeterRegistry`), and it is worth writing down because
"the dashboard shows 0 on replica B" is exactly the kind of thing an operator files a bug about.

## What this does and does not prove

**Does:** the Redis channel is really wired end to end (publish → subscribe → reload); the reconciler really
catches a lost broadcast; the two replicas really read the same database; meters are per process.

**Does not:** anything about running under load with two replicas, or about the rate limiters' Redis behaviour
with several replicas (that one is covered by the `@Tag("redis")` tests). And it is one machine, so no
network partition was simulated — the Redis "outage" here was a clean stop.

## What went wrong the first time (worth knowing)

The cluster profile was written but the jar was not rebuilt before starting the replicas, so both came up
against the default profile's `jdbc:h2:mem:` — two private in-memory databases, each with its own
`config_version` table, and a publish on A was invisible to B for a reason that had nothing to do with the
control plane. The log line that gave it away was Flyway's `Database: jdbc:h2:mem:modelgate`; with the
profile really in the jar it reads `jdbc:h2:tcp://127.0.0.1:9092/modelgate`.

Also: H2's TCP server refuses to create a database unless started with `-ifNotExists`, which is what the
first attempt hit (`Database "..." not found ... [90149-232]`).
