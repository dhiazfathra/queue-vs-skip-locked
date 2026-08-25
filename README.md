# queue-vs-skip-locked

> **Status: measured.** 51 cells in `results/raw/`, 4 reps each with rep 1
> discarded, `results/summary.md` written. All three arms uphold at-least-once
> under a real `kill -9` of a worker: zero jobs lost. The measured difference is
> recovery _latency_, not durability — see `results/summary.md`, and read its
> Flags section before quoting any p99: the concurrency-1 and -4 cells are
> saturated by design, so their percentiles are not stationary quantities.

When do you actually need a message broker, and what does a Postgres-only
queue cost instead? Three arms process the same job payload with the same
handler and the same at-least-once durability intent:

| arm          | transport                                                                                                                                                     | durability                                                                                                                                                                                                                                                                                                             |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `skiplocked` | Postgres 18 `jobs` table, `SELECT ... FOR UPDATE SKIP LOCKED` claim loop, N worker goroutines                                                                 | job row is durable on insert (committed transaction); a claim is a committed `UPDATE status='claimed'` + `INSERT INTO claims`; a crashed worker's claim is only reclaimed once it's been `status='claimed'` longer than `-stale-after` (2s in these runs) — this is the whole "ack" story, there is no separate broker |
| `rabbitmq`   | RabbitMQ 4 (`rabbitmq:4-management-alpine`), durable queue, persistent messages, publisher confirms on produce, manual ack on consume, prefetch = concurrency | queue and messages declared `durable`/`persistent`; producer waits for the broker's publisher confirm before considering a job enqueued; consumer acks only after Postgres records the completion, so a crash between "job done" and "ack" is what produces at-least-once redelivery                                   |
| `bullmq`     | BullMQ 5.34 on Redis 7.2, `Worker` with `concurrency` option, default retry/backoff                                                                           | jobs added with `removeOnComplete`/`removeOnFail` off the happy path is not relevant; durability is Redis's AOF-less default (no `appendonly` config is set — see caveat below) and BullMQ's stalled-job detection (`stalledInterval`/`maxStalledCount`) for redelivering jobs whose worker died mid-processing        |

**Caveat stated up front, where broker comparisons usually cheat:** the
`bullmq` arm's durability is bounded by Redis's default persistence (RDB
snapshotting only, no AOF enabled in `docker-compose.yml`). A container-level
crash of the Redis broker itself (not tested here — only a _worker_ crash
is) could lose acknowledged-but-unflushed state that RabbitMQ's fsync'd
message store and Postgres's WAL would not. The crash injection in this repo
kills a _worker process_, not the queue's own storage backend, for all three
arms — that keeps the comparison apples-to-apples but does not exercise
broker-storage durability.

## Ground truth (common to every arm)

Every job carries a deterministic, monotonically increasing `job_id`.
Regardless of which arm is producing/consuming it, the producer plants a row
in Postgres `planted(job_id, enqueued_at)` before/at the moment it hands the
job to that arm's transport. Every worker, on every arm, writes a `claims`
row on claim/delivery and a `completions` row on finish, to the _same_
Postgres database. `cmd/reconcile` does exact set arithmetic over
`planted`/`claims`/`completions` — never sampling, never estimation — to
compute lost/duplicated/redelivered counts and latency percentiles
identically across arms. See `results/README.md` for the full field list.

## Method

- **Open-loop load.** `cmd/producer` (Go, for `skiplocked`/`rabbitmq`) and
  `bullmq-worker/producer.mjs` (Node) enqueue on an **absolute** arrival
  schedule: tick _i_ fires at `start + i*interval` regardless of how long an
  enqueue takes, with enqueues running concurrently up to a 256-deep
  in-flight cap. A slow consumer shows up as growing backlog and rising
  claim/e2e latency, never as a throttled producer. Both producers report
  `offered`, `sent`, `dropped` and `late` counts, and warn when the load
  generator itself could not hold the offered rate.

  Both producers originally slept for `interval` _after_ awaiting each
  enqueue, which made the real period `interval + enqueue_latency` — a closed
  loop wearing an open loop's clothes, throttling itself precisely when the
  backend slowed. It delivered 103 jobs/s against an offered 500/s. That
  defect would have hidden the crossover this experiment exists to find,
  since every arm would have appeared to keep up.

- **Rate.** A single fixed offered rate (500 jobs/s) is used across every
  concurrency level for a given arm, rather than a rate calibrated per cell:
  the _point_ of the sweep is to find the concurrency at which each arm stops
  keeping up with that fixed rate (the crossover), which a per-cell
  calibrated rate would hide by construction.
- **Duration.** 15s of producing at 500/s = ~7,500 samples per cell, giving
  ample density above the p99 threshold (compare: `hop-depth-cost` found 20s
  at 20 req/s left ~4 samples above p99 and made the p99 a coin flip — here
  the sample count is roughly 3 orders of magnitude higher).
- **Reps.** 4 reps per cell, discarding rep 1 as warm-up; kept reps whose p99
  e2e latency disagrees by >20% are flagged in `results/summary.md`.
- **Crash injection.** A real `kill -9` against one worker _process_
  (`SIGKILL`, not a simulated `os.Exit`), fired partway through the load
  window, with a replacement worker started immediately after. Crash cells
  use a wider simulated handler time (80ms vs. 5ms) to raise the odds of
  catching a job genuinely in flight at the kill instant. Reconciled against
  planted ground truth for exact lost/duplicated/redelivered counts and
  redelivery-delay percentiles.
- **Digests.** Pinned by content digest in `docker-compose.yml`:
  - `postgres@sha256:d3e1620b530c944afa6e887d22eb899824da68e19c52024bf98f5220c88a65b2` (`postgres:18-alpine`)
  - `redis@sha256:ccd6aa8d45ff3f033d6fa15b8cc1a50579f65c89f38cf9bb607a954c4f2128ed` (`redis:7.2-alpine`)
  - `rabbitmq@sha256:a1a5dd841347af3e32355fd58ac530e831fd394c49e299f862e2fd4ab331cd79` (`rabbitmq:4-management-alpine`, server version 4.3.5)
  - Go 1.23+ (module `go.mod`), Node 24.16.0, BullMQ 5.34.4.

## Quickstart

```sh
make bench   # brings Postgres/Redis/RabbitMQ up, builds binaries, runs the
             # full sweep under scripts/run.sh, writes results/summary.md
             # and results/raw/*.json, brings the stack back down
make test    # go test ./...
make lint    # golangci-lint run
```

`scripts/run.sh` is skip-if-exists per cell: delete one
`results/raw/<cell>.json` file to re-measure just that cell. It acquires the
shared cross-experiment benchmark lock at `/tmp/expbrief/benchlock.sh` before
the first measurement and releases it after the last, retrying rather than
bypassing if another experiment currently holds it.

## What this does NOT test

- Broker/Redis _storage-backend_ crash (only a worker process is killed).
- Multi-node Postgres/RabbitMQ/Redis clustering or failover.
- Network partitions — this is a single-host benchmark (arms compared on the
  same machine, same Docker daemon).
