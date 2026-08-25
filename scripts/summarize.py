#!/usr/bin/env python3
"""Read results/raw/*.json (one per cell/rep, written by cmd/reconcile) and write
results/summary.md.

Everything here is a gate as much as a report. Nothing is trusted because it
parsed: each raw file is checked for completeness (a sibling experiment shipped
a truncated summary because its summarizer crashed and nothing measured the
output), every arm including the Postgres baseline goes through the SAME sanity
checks (in a sibling experiment the baseline was the contaminated cell and every
delta was measured against it), and any cell without the sample density to
support a p99 is flagged rather than quietly reported.
"""

import json
import glob
import os
import statistics
import sys
from collections import defaultdict

RAW = "results/raw"
OUT = "results/summary.md"

# Every field cmd/reconcile is contracted to emit. A raw file missing any of
# these is treated as truncated/corrupt, not as a cell with a default value.
REQUIRED = [
    "arm",
    "concurrency",
    "rep",
    "crash",
    "planted",
    "completed_distinct",
    "lost",
    "backlog",
    "duplicated",
    "duplicate_completion_rows",
    "redelivered",
    "throughput_jobs_per_sec",
    "claim_latency_p50_ms",
    "claim_latency_p99_ms",
    "e2e_latency_p50_ms",
    "e2e_latency_p99_ms",
    "redelivery_delay_p50_ms",
    "redelivery_delay_p99_ms",
    "e2e_sample_count",
    "wall_seconds",
    "completed_within_load_window",
    "sustained_throughput_jobs_per_sec",
]

# A p99 needs samples above it to mean anything. 200 above p99 => 20,000
# samples. Cells below this get their p99 flagged as an estimate.
MIN_SAMPLES_FOR_P99 = 20000
MIN_ABOVE_P99 = 200


def load():
    """Load every raw file, hard-failing on an incomplete one."""
    paths = sorted(glob.glob(f"{RAW}/*.json"))
    if not paths:
        sys.exit(f"{RAW} is empty: nothing measured, refusing to write a summary")
    cells, crashes, broken = defaultdict(list), [], []
    for path in paths:
        if os.path.getsize(path) == 0:
            broken.append((path, "zero bytes"))
            continue
        try:
            with open(path) as f:
                d = json.load(f)
        except json.JSONDecodeError as e:
            broken.append((path, f"unparseable JSON ({e})"))
            continue
        missing = [k for k in REQUIRED if k not in d or d[k] is None]
        if missing:
            broken.append((path, f"missing fields: {', '.join(missing)}"))
            continue
        (crashes if d["crash"] else cells[(d["arm"], d["concurrency"])]).append(d)
    return cells, crashes, broken, len(paths)


def median(xs):
    return statistics.median(xs) if xs else 0.0


def offered_gate(all_cells, flags):
    """Flag any cell where the PRODUCER failed to offer the nominal load.

    The offered rate is fixed by design, so `planted` must be identical in
    every cell. One cell in the first accepted sweep dropped 36% of its
    arrivals (planted 12,781 instead of 20,000, achieved 319/s of 500/s) and
    nothing caught it: the per-cell offered rate was DERIVED from that cell's
    own planted count, so the cell was silently graded against the reduced
    load it managed to produce instead of the load the sweep intended. A cell
    that was not offered the same load is not comparable and must not sit in
    the same matrix unflagged.
    """
    counts = sorted(d["planted"] for d in all_cells)
    if not counts:
        return
    nominal = counts[len(counts) // 2]  # modal/median cell is the intended load
    for d in all_cells:
        if d["planted"] < 0.99 * nominal:
            flags.append(
                f"**{d['arm']} @ conc {d['concurrency']} rep {d['rep']}"
                f"{' crash' if d['crash'] else ''}: producer offered only "
                f"{d['planted']} of {nominal} jobs "
                f"({d['planted'] / nominal:.0%}) — the load generator failed "
                "its own gate in this cell, so it is NOT comparable to the "
                "others and must be re-run**"
            )


def main():
    cells, crashes, broken, n_files = load()
    flags = []
    offered_gate([x for v in cells.values() for x in v] + crashes, flags)
    for path, why in broken:
        flags.append(f"**INCOMPLETE RAW FILE** `{path}`: {why} — cell excluded")

    L = [
        "# queue-vs-skip-locked — results summary\n",
        f"{n_files} raw per-rep files in `{RAW}/`, "
        f"{len(broken)} rejected as incomplete.",
        "Rep 1 of every cell is discarded as warm-up; the medians below are over "
        "the remaining kept reps. The `skiplocked` arm is the baseline (no broker "
        "at all) and is held to exactly the same gates as the two broker arms.\n",
        "## Sweep matrix\n",
        "Offered load is open-loop and identical in every cell, so a cell that "
        "cannot keep up shows up as low sustained throughput and high latency, "
        "never as a throttled producer.\n",
        "| arm | conc | kept reps | median sustained jobs/s | offered jobs/s | "
        "keeps up | claim p50/p99 ms | e2e p50/p99 ms | p99 spread | e2e samples |",
        "|---|---|---|---|---|---|---|---|---|---|",
    ]

    crossover = defaultdict(list)
    for (arm, conc), reps in sorted(cells.items()):
        kept = sorted(reps, key=lambda d: d["rep"])[1:] if len(reps) > 1 else reps
        if not kept:
            continue
        if len(reps) == 1:
            flags.append(
                f"{arm} @ conc {conc}: only one rep exists, so the warm-up rep "
                "could not be discarded — this cell's numbers include warm-up"
            )
        sustained = [d["sustained_throughput_jobs_per_sec"] for d in kept]
        e2e99 = [d["e2e_latency_p99_ms"] for d in kept]
        samples = [d["e2e_sample_count"] for d in kept]

        spread_txt = "n/a"
        if len(e2e99) > 1 and min(e2e99) > 0:
            spread = (max(e2e99) - min(e2e99)) / min(e2e99)
            spread_txt = f"{spread:.0%}"
            if spread > 0.20:
                flags.append(
                    f"{arm} @ conc {conc}: kept reps disagree by {spread:.0%} at "
                    f"p99 e2e ({min(e2e99):.0f}–{max(e2e99):.0f} ms) — above the "
                    "20% threshold, treat this cell's p99 as unstable"
                )

        med_samples = median(samples)
        if med_samples < MIN_SAMPLES_FOR_P99:
            above = med_samples * 0.01
            flags.append(
                f"{arm} @ conc {conc}: only ~{med_samples:.0f} e2e samples "
                f"(~{above:.0f} above p99, target {MIN_ABOVE_P99}) — this cell is "
                "saturated, so most planted jobs never completed and its p99 is "
                "an estimate over the completed subset"
            )

        offered = kept[0]["planted"] / kept[0]["wall_seconds"]
        keeps_up = median(sustained) >= 0.95 * offered
        crossover[arm].append((conc, keeps_up))

        # Same gates for the baseline as for the treatment arms.
        for d in kept:
            if d["lost"] > 0:
                flags.append(
                    f"**{arm} @ conc {conc} rep {d['rep']}: lost {d['lost']} "
                    "job(s) with NO crash injected** — an at-least-once "
                    "violation in a clean cell"
                )
            if d["completed_distinct"] > d["planted"]:
                flags.append(
                    f"**{arm} @ conc {conc} rep {d['rep']}: completed "
                    f"{d['completed_distinct']} > planted {d['planted']}** — "
                    "physically impossible, state leaked between cells"
                )
            if d["sustained_throughput_jobs_per_sec"] > 1.05 * offered:
                flags.append(
                    f"**{arm} @ conc {conc} rep {d['rep']}: sustained "
                    f"{d['sustained_throughput_jobs_per_sec']:.0f}/s exceeds the "
                    f"offered {offered:.0f}/s** — physically impossible"
                )

        L.append(
            f"| {arm} | {conc} | {len(kept)} | {median(sustained):.1f} | "
            f"{offered:.0f} | {'yes' if keeps_up else 'NO'} | "
            f"{median([d['claim_latency_p50_ms'] for d in kept]):.1f}/"
            f"{median([d['claim_latency_p99_ms'] for d in kept]):.1f} | "
            f"{median([d['e2e_latency_p50_ms'] for d in kept]):.1f}/"
            f"{median(e2e99):.1f} | {spread_txt} | {med_samples:.0f} |"
        )

    L.append(
        "\n## Crossover: where each arm stops keeping up with the fixed offered rate\n"
    )
    for arm, points in sorted(crossover.items()):
        points.sort()
        keeps = [c for c, ok in points if ok]
        drops = [c for c, ok in points if not ok]
        if keeps and drops:
            L.append(
                f"- **{arm}**: keeps up from concurrency {min(keeps)} "
                f"(highest {max(keeps)}); falls behind at {sorted(drops)}."
            )
        elif keeps:
            L.append(
                f"- **{arm}**: keeps up at every tested concurrency {sorted(keeps)}."
            )
        else:
            L.append(
                f"- **{arm}**: never keeps up at the offered rate anywhere in "
                f"the tested range {sorted(c for c, _ in points)} — the crossover "
                "is above concurrency 64 for this arm."
            )

    L.append(
        "\n## Reconciliation (exact set arithmetic against the `planted` ground truth)\n"
    )
    L.append(
        "`claimed` = planted − backlog. `backlog` is a job no worker ever "
        "delivered (the expected open-loop saturation signal); `lost` is a job a "
        "worker DID claim and never completed (the only at-least-once violation). "
        "Conflating the two is what invalidated this repo's previous sweep.\n"
    )
    L.append(
        "| arm | conc | rep | crash | planted | claimed | completed | backlog | lost | duplicated | redelivered |"
    )
    L.append("|---|---|---|---|---|---|---|---|---|---|---|")
    for d in sorted(
        [x for v in cells.values() for x in v] + crashes,
        key=lambda d: (d["arm"], d["concurrency"], d["crash"], d["rep"]),
    ):
        L.append(
            f"| {d['arm']} | {d['concurrency']} | {d['rep']} | "
            f"{'yes' if d['crash'] else '—'} | {d['planted']} | "
            f"{d['planted'] - d['backlog']} | {d['completed_distinct']} | "
            f"{d['backlog']} | **{d['lost']}** | {d['duplicated']} | {d['redelivered']} |"
        )

    L.append("\n## Crash injection: real `kill -9` of one worker process mid-window\n")
    L.append(
        "Handler work is widened to 80 ms in these cells so a job is reliably "
        "in flight at the kill instant. `lost > 0` disqualifies an arm's "
        "at-least-once claim.\n"
    )
    L.append(
        "| arm | conc | planted | claimed | completed | lost | duplicated | dup rows | redelivered | redelivery delay p50/p99 ms |"
    )
    L.append("|---|---|---|---|---|---|---|---|---|---|")
    if not crashes:
        L.append("| _no crash cells present_ |||||||||| ")
        flags.append("no crash-injection cell was measured")
    for d in sorted(crashes, key=lambda d: d["arm"]):
        L.append(
            f"| {d['arm']} | {d['concurrency']} | {d['planted']} | "
            f"{d['planted'] - d['backlog']} | {d['completed_distinct']} | "
            f"**{d['lost']}** | {d['duplicated']} | "
            f"{d['duplicate_completion_rows']} | {d['redelivered']} | "
            f"{d['redelivery_delay_p50_ms']:.1f}/{d['redelivery_delay_p99_ms']:.1f} |"
        )
        if d["lost"] > 0:
            flags.append(
                f"**DISQUALIFYING: {d['arm']} lost {d['lost']} job(s) under "
                "crash injection — at-least-once not upheld**"
            )
        # redelivered == 0 means "the kill caught nothing" ONLY when nothing was
        # lost either. With lost > 0 the kill demonstrably caught jobs in flight
        # and they were never handed back — so firing this flag there suppressed
        # a real result by calling it inconclusive. Both directions of that
        # mistake were live at once: this said the cell proved nothing while the
        # line above called it disqualifying.
        if d["redelivered"] == 0 and d["lost"] == 0:
            flags.append(
                f"{d['arm']}: crash cell shows redelivered=0 and lost=0, so the "
                "kill did not catch a job in flight — the crash result for "
                "this arm proves nothing"
            )
        elif d["redelivered"] == 0 and d["lost"] > 0:
            flags.append(
                f"{d['arm']}: {d['lost']} claimed jobs never completed and none "
                "were redelivered within the window. Confirm the arm's reclaim "
                "timeout is shorter than the measurement window before reading "
                "this as loss — a timeout longer than the window produces this "
                "exact signature without losing anything"
            )

    L.append("\n## Flags\n")
    if flags:
        L.append("Every item below is a caveat on a number above, not a footnote.\n")
        L.extend(f"- {f}" for f in flags)
    else:
        L.append(
            "None. No cell tripped a completeness, plausibility, "
            "rep-agreement, or sample-density gate."
        )

    out = "\n".join(L) + "\n"
    with open(OUT, "w") as f:
        f.write(out)
    # A summarizer that crashes halfway must not leave a plausible-looking
    # short file behind unnoticed.
    written = os.path.getsize(OUT)
    if written < 500:
        sys.exit(f"{OUT} is only {written} bytes — refusing to call that a summary")
    print(out)
    print(f"[summarize] wrote {OUT} ({written} bytes, {len(flags)} flags)")


if __name__ == "__main__":
    main()
