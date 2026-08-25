# results/raw file naming and fields

One JSON file per (arm, concurrency, rep), written by `cmd/reconcile`:

```
<arm>-c<concurrency>-rep<rep>[-crash].json
```

- `arm` — `skiplocked` | `rabbitmq` | `bullmq`
- `concurrency` — worker concurrency for this cell (1, 4, 16, 64)
- `rep` — repetition number; rep 1 is discarded as warm-up in `results/summary.md`
- `-crash` suffix — this rep included a real `kill -9` of one worker process mid-window

## Fields

| field                               | meaning                                                                                                                                                                                                                                            |
| ----------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `planted`                           | rows in Postgres `planted` — ground truth, one per job actually enqueued                                                                                                                                                                           |
| `completed_distinct`                | distinct job ids with >=1 completion row (job eventually finished, possibly after the load window / after drain)                                                                                                                                   |
| `lost`                              | planted jobs with zero completion rows after producing + drain — DISQUALIFYING if nonzero under crash                                                                                                                                              |
| `duplicated`                        | planted jobs with >1 completion rows (at-least-once redelivery led to reprocessing)                                                                                                                                                                |
| `duplicate_completion_rows`         | total extra completion rows beyond the first, across all duplicated jobs                                                                                                                                                                           |
| `redelivered`                       | planted jobs claimed more than once (claims-table rows > 1)                                                                                                                                                                                        |
| `throughput_jobs_per_sec`           | `completed_distinct / wall_seconds` — includes jobs that only finished during drain                                                                                                                                                                |
| `sustained_throughput_jobs_per_sec` | `completed_within_load_window / wall_seconds` — only jobs whose first completion landed within [first job's enqueue, +wall_seconds]; this is the number that shows whether the arm kept up with the offered rate in real time, not just eventually |
| `completed_within_load_window`      | numerator above                                                                                                                                                                                                                                    |
| `claim_latency_p50_ms` / `p99`      | first-claim time minus enqueue time                                                                                                                                                                                                                |
| `e2e_latency_p50_ms` / `p99`        | first-completion time minus enqueue time                                                                                                                                                                                                           |
| `redelivery_delay_p50_ms` / `p99`   | last-claim minus first-claim, over jobs claimed more than once                                                                                                                                                                                     |
| `e2e_sample_count`                  | number of jobs with at least one completion (denominator for the e2e percentiles)                                                                                                                                                                  |
| `wall_seconds`                      | producer duration for this cell (the `-dur` given to `scripts/run.sh`, not including the drain period)                                                                                                                                             |

All fields come from exact queries against Postgres (`planted`, `claims`, `completions` tables) — no sampling, no estimation.

## Why there are no measurements here yet

The harness is complete and every arm has been smoke-tested end to end, but no
measurement in this repository has been accepted as valid. An earlier sweep
produced seven cells that were discarded rather than committed, because the
reconciler at the time counted _backlog_ as _data loss_: the producer is
open-loop and deliberately offers more than a slow arm can consume, so a
healthy `skiplocked` cell at concurrency 1 was reported as `lost=5984` when
those jobs were simply still queued. `lost` now means a job a worker actually
claimed and never completed — the only number that disqualifies an arm — and
`backlog` counts jobs never delivered at all.

Those seven cells could not be recomputed, because `cmd/reconcile` derives its
verdict from database state at the end of each cell and that state is gone once
the next cell truncates it. Re-run `make bench` to produce a clean set.
