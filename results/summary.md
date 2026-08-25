# queue-vs-skip-locked — results summary

51 raw per-rep files in `results/raw/`, 0 rejected as incomplete.
Rep 1 of every cell is discarded as warm-up; the medians below are over the remaining kept reps. The `skiplocked` arm is the baseline (no broker at all) and is held to exactly the same gates as the two broker arms.

## Sweep matrix

Offered load is open-loop and identical in every cell, so a cell that cannot keep up shows up as low sustained throughput and high latency, never as a throttled producer.

| arm        | conc | kept reps | median sustained jobs/s | offered jobs/s | keeps up | claim p50/p99 ms | e2e p50/p99 ms  | p99 spread | e2e samples |
| ---------- | ---- | --------- | ----------------------- | -------------- | -------- | ---------------- | --------------- | ---------- | ----------- |
| bullmq     | 1    | 3         | 67.7                    | 500            | NO       | 20410.9/42989.2  | 20419.9/42999.1 | 1%         | 3256        |
| bullmq     | 4    | 3         | 285.9                   | 500            | NO       | 10540.3/21847.2  | 10548.9/21856.4 | 5%         | 13942       |
| bullmq     | 16   | 3         | 500.0                   | 500            | yes      | 4.7/20.4         | 12.9/34.3       | 232%       | 20000       |
| bullmq     | 64   | 3         | 500.0                   | 500            | yes      | 4.7/38.6         | 12.8/54.9       | 15%        | 20000       |
| rabbitmq   | 1    | 3         | 68.3                    | 500            | NO       | 20203.6/42983.8  | 20212.2/43000.3 | 0%         | 3305        |
| rabbitmq   | 4    | 3         | 275.3                   | 500            | NO       | 10624.9/22252.9  | 10644.6/22260.5 | 3%         | 13680       |
| rabbitmq   | 16   | 3         | 499.9                   | 500            | yes      | 4.2/21.6         | 13.0/36.5       | 56%        | 20000       |
| rabbitmq   | 64   | 3         | 499.9                   | 500            | yes      | 4.2/16.3         | 13.0/32.1       | 115%       | 20000       |
| skiplocked | 1    | 3         | 59.7                    | 500            | NO       | 21001.6/43741.1  | 21010.0/43755.2 | 2%         | 2893        |
| skiplocked | 4    | 3         | 250.0                   | 500            | NO       | 11477.6/25298.0  | 11486.4/25313.3 | 10%        | 12159       |
| skiplocked | 16   | 3         | 499.6                   | 500            | yes      | 4.8/129.3        | 16.2/149.7      | 286%       | 20000       |
| skiplocked | 64   | 3         | 499.6                   | 500            | yes      | 7.1/57.6         | 25.3/232.1      | 3%         | 20000       |

## Crossover: where each arm stops keeping up with the fixed offered rate

- **bullmq**: keeps up from concurrency 16 (highest 64); falls behind at [1, 4].
- **rabbitmq**: keeps up from concurrency 16 (highest 64); falls behind at [1, 4].
- **skiplocked**: keeps up from concurrency 16 (highest 64); falls behind at [1, 4].

## Reconciliation (exact set arithmetic against the `planted` ground truth)

`claimed` = planted − backlog. `backlog` is a job no worker ever delivered (the expected open-loop saturation signal); `lost` is a job a worker DID claim and never completed (the only at-least-once violation). Conflating the two is what invalidated this repo's previous sweep.

| arm        | conc | rep | crash | planted | claimed | completed | backlog | lost  | duplicated | redelivered |
| ---------- | ---- | --- | ----- | ------- | ------- | --------- | ------- | ----- | ---------- | ----------- |
| bullmq     | 1    | 1   | —     | 20000   | 3370    | 3370      | 16630   | **0** | 0          | 0           |
| bullmq     | 1    | 2   | —     | 20000   | 3256    | 3256      | 16744   | **0** | 0          | 0           |
| bullmq     | 1    | 3   | —     | 20000   | 3315    | 3315      | 16685   | **0** | 0          | 0           |
| bullmq     | 1    | 4   | —     | 20000   | 3231    | 3231      | 16769   | **0** | 0          | 0           |
| bullmq     | 4    | 1   | —     | 20000   | 13329   | 13329     | 6671    | **0** | 0          | 0           |
| bullmq     | 4    | 2   | —     | 20000   | 13489   | 13489     | 6511    | **0** | 0          | 0           |
| bullmq     | 4    | 3   | —     | 20000   | 13942   | 13942     | 6058    | **0** | 0          | 0           |
| bullmq     | 4    | 4   | —     | 20000   | 13958   | 13958     | 6042    | **0** | 0          | 0           |
| bullmq     | 16   | 1   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 16   | 2   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 16   | 3   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 16   | 4   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 64   | 1   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 64   | 2   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 64   | 3   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 64   | 4   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| bullmq     | 64   | 1   | yes   | 20000   | 20000   | 20000     | 0       | **0** | 1          | 42          |
| rabbitmq   | 1    | 1   | —     | 20000   | 3421    | 3421      | 16579   | **0** | 0          | 0           |
| rabbitmq   | 1    | 2   | —     | 20000   | 3322    | 3322      | 16678   | **0** | 0          | 0           |
| rabbitmq   | 1    | 3   | —     | 20000   | 3305    | 3305      | 16695   | **0** | 0          | 0           |
| rabbitmq   | 1    | 4   | —     | 20000   | 3242    | 3242      | 16758   | **0** | 0          | 0           |
| rabbitmq   | 4    | 1   | —     | 20000   | 13375   | 13375     | 6625    | **0** | 0          | 0           |
| rabbitmq   | 4    | 2   | —     | 20000   | 13680   | 13680     | 6320    | **0** | 0          | 0           |
| rabbitmq   | 4    | 3   | —     | 20000   | 13763   | 13763     | 6237    | **0** | 0          | 0           |
| rabbitmq   | 4    | 4   | —     | 20000   | 13581   | 13581     | 6419    | **0** | 0          | 0           |
| rabbitmq   | 16   | 1   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 16   | 2   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 16   | 3   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 16   | 4   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 64   | 1   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 64   | 2   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 64   | 3   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 64   | 4   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| rabbitmq   | 64   | 1   | yes   | 20000   | 20000   | 20000     | 0       | **0** | 1          | 42          |
| skiplocked | 1    | 1   | —     | 19198   | 2459    | 2459      | 16739   | **0** | 0          | 0           |
| skiplocked | 1    | 2   | —     | 20000   | 2572    | 2572      | 17428   | **0** | 0          | 0           |
| skiplocked | 1    | 3   | —     | 20000   | 2915    | 2915      | 17085   | **0** | 0          | 0           |
| skiplocked | 1    | 4   | —     | 20000   | 2893    | 2893      | 17107   | **0** | 0          | 0           |
| skiplocked | 4    | 1   | —     | 20000   | 11620   | 11620     | 8380    | **0** | 0          | 0           |
| skiplocked | 4    | 2   | —     | 20000   | 12159   | 12159     | 7841    | **0** | 0          | 0           |
| skiplocked | 4    | 3   | —     | 20000   | 12968   | 12968     | 7032    | **0** | 0          | 0           |
| skiplocked | 4    | 4   | —     | 20000   | 11755   | 11755     | 8245    | **0** | 0          | 0           |
| skiplocked | 16   | 1   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 16   | 2   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 16   | 3   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 16   | 4   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 64   | 1   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 64   | 2   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 64   | 3   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 64   | 4   | —     | 20000   | 20000   | 20000     | 0       | **0** | 0          | 0           |
| skiplocked | 64   | 1   | yes   | 20000   | 20000   | 20000     | 0       | **0** | 0          | 42          |

## Crash injection: real `kill -9` of one worker process mid-window

Handler work is widened to 80 ms in these cells so a job is reliably in flight at the kill instant. `lost > 0` disqualifies an arm's at-least-once claim.

| arm        | conc | planted | claimed | completed | lost  | duplicated | dup rows | redelivered | redelivery delay p50/p99 ms |
| ---------- | ---- | ------- | ------- | --------- | ----- | ---------- | -------- | ----------- | --------------------------- |
| bullmq     | 64   | 20000   | 20000   | 20000     | **0** | 1          | 1        | 42          | 2310.1/2343.5               |
| rabbitmq   | 64   | 20000   | 20000   | 20000     | **0** | 1          | 1        | 42          | 128.3/140.7                 |
| skiplocked | 64   | 20000   | 20000   | 20000     | **0** | 0          | 0        | 42          | 2727.1/3001.6               |

## Flags

Every item below is a caveat on a number above, not a footnote.

- **skiplocked @ conc 1 rep 1: producer offered only 19198 of 20000 jobs (96%) — the load generator failed its own gate in this cell, so it is NOT comparable to the others and must be re-run**
- bullmq @ conc 1: only ~3256 e2e samples (~33 above p99, target 200) — this cell is saturated, so most planted jobs never completed and its p99 is an estimate over the completed subset
- bullmq @ conc 4: only ~13942 e2e samples (~139 above p99, target 200) — this cell is saturated, so most planted jobs never completed and its p99 is an estimate over the completed subset
- bullmq @ conc 16: kept reps disagree by 232% at p99 e2e (34–112 ms) — above the 20% threshold, treat this cell's p99 as unstable
- rabbitmq @ conc 1: only ~3305 e2e samples (~33 above p99, target 200) — this cell is saturated, so most planted jobs never completed and its p99 is an estimate over the completed subset
- rabbitmq @ conc 4: only ~13680 e2e samples (~137 above p99, target 200) — this cell is saturated, so most planted jobs never completed and its p99 is an estimate over the completed subset
- rabbitmq @ conc 16: kept reps disagree by 56% at p99 e2e (30–46 ms) — above the 20% threshold, treat this cell's p99 as unstable
- rabbitmq @ conc 64: kept reps disagree by 115% at p99 e2e (30–65 ms) — above the 20% threshold, treat this cell's p99 as unstable
- skiplocked @ conc 1: only ~2893 e2e samples (~29 above p99, target 200) — this cell is saturated, so most planted jobs never completed and its p99 is an estimate over the completed subset
- skiplocked @ conc 4: only ~12159 e2e samples (~122 above p99, target 200) — this cell is saturated, so most planted jobs never completed and its p99 is an estimate over the completed subset
- skiplocked @ conc 16: kept reps disagree by 286% at p99 e2e (60–233 ms) — above the 20% threshold, treat this cell's p99 as unstable
