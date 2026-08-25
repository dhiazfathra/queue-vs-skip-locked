#!/usr/bin/env python3
"""Read results/raw/*.json (one per cell/rep, written by cmd/reconcile) and
write results/summary.md: per-arm/concurrency medians across kept reps (rep 1
discarded as warm-up), the crossover concurrency, and crash-injection counts.
Flags any cell whose kept reps disagree by >20% on p99 e2e latency.
"""
import json
import glob
import statistics
from collections import defaultdict

RAW = "results/raw"


def load():
    cells = defaultdict(list)  # (arm, conc) -> [rep dicts], normal reps only
    crashes = []
    for path in sorted(glob.glob(f"{RAW}/*.json")):
        with open(path) as f:
            d = json.load(f)
        if d.get("crash"):
            crashes.append(d)
        else:
            cells[(d["arm"], d["concurrency"])].append(d)
    return cells, crashes


def median(xs):
    return statistics.median(xs) if xs else 0.0


def main():
    cells, crashes = load()
    lines = ["# queue-vs-skip-locked — results summary\n"]
    lines.append("Rep 1 of each cell is discarded as warm-up. Medians below are over the remaining kept reps.\n")
    lines.append("| arm | concurrency | kept reps | median sustained jobs/s | claim p50/p99 ms | e2e p50/p99 ms | flagged |")
    lines.append("|---|---|---|---|---|---|---|")

    flagged = []
    crossover = {}
    for (arm, conc), reps in sorted(cells.items()):
        kept = sorted(reps, key=lambda d: d["rep"])[1:] if len(reps) > 1 else reps
        if not kept:
            continue
        sustained = [d["sustained_throughput_jobs_per_sec"] for d in kept]
        claim50 = [d["claim_latency_p50_ms"] for d in kept]
        claim99 = [d["claim_latency_p99_ms"] for d in kept]
        e2e50 = [d["e2e_latency_p50_ms"] for d in kept]
        e2e99 = [d["e2e_latency_p99_ms"] for d in kept]
        flag = ""
        if len(e2e99) > 1 and min(e2e99) > 0:
            spread = (max(e2e99) - min(e2e99)) / min(e2e99)
            if spread > 0.20:
                flag = f"p99 spread {spread:.0%}"
                flagged.append((arm, conc, spread))
        planted = kept[0]["planted"]
        keeps_up = median(sustained) >= 0.95 * (planted / kept[0]["wall_seconds"])
        crossover.setdefault(arm, []).append((conc, keeps_up))
        lines.append(
            f"| {arm} | {conc} | {len(kept)} | {median(sustained):.1f} | "
            f"{median(claim50):.1f}/{median(claim99):.1f} | {median(e2e50):.1f}/{median(e2e99):.1f} | {flag} |"
        )

    lines.append("\n## Crossover: highest concurrency where the arm keeps up with the offered rate\n")
    for arm, points in crossover.items():
        points.sort()
        keeps = [c for c, ok in points if ok]
        drops = [c for c, ok in points if not ok]
        if drops and keeps:
            lines.append(f"- **{arm}**: keeps up through concurrency {max(keeps)}, falls behind at {min(drops)}.")
        elif keeps and not drops:
            lines.append(f"- **{arm}**: keeps up at every tested concurrency ({points}) — null result on the crossover for this arm.")
        else:
            lines.append(f"- **{arm}**: never keeps up in the tested range ({points}).")

    lines.append("\n## Crash injection (SIGKILL one worker mid-stream)\n")
    lines.append("| arm | concurrency | planted | lost | duplicated | redelivered | redelivery p50/p99 ms |")
    lines.append("|---|---|---|---|---|---|---|")
    for d in crashes:
        lines.append(
            f"| {d['arm']} | {d['concurrency']} | {d['planted']} | **{d['lost']}** | {d['duplicated']} | "
            f"{d['redelivered']} | {d['redelivery_delay_p50_ms']:.1f}/{d['redelivery_delay_p99_ms']:.1f} |"
        )
        if d["lost"] > 0:
            lines.append(f"\n**DISQUALIFYING: {d['arm']} lost {d['lost']} job(s) under crash injection.**\n")

    if flagged:
        lines.append("\n## Flagged cells (kept reps disagree >20% on p99)\n")
        for arm, conc, spread in flagged:
            lines.append(f"- {arm} @ concurrency {conc}: {spread:.0%} spread")

    out = "\n".join(lines) + "\n"
    with open("results/summary.md", "w") as f:
        f.write(out)
    print(out)


if __name__ == "__main__":
    main()
