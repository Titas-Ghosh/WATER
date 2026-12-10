"""Sweep load for every protocol over several seeds; print a table and write results.csv.

    python run.py              # default sweep
    python run.py --seeds 3    # quicker
"""

from __future__ import annotations

import argparse
import csv
import statistics
from dataclasses import replace
from pathlib import Path

from sim import PROTOCOLS, Config, simulate

METRICS = [
    ("placed_pct", "placed %"),
    ("half_started_pct", "half-started workflows %"),
    ("wasted_pct", "capacity wasted %"),
    ("median_start", "median start (s)"),
    ("p95_start", "p95 start (s)"),
    ("attempts_per_wf", "attempts per workflow"),
]


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--seeds", type=int, default=10)
    p.add_argument("--loads", type=float, nargs="+", default=[0.5, 0.7, 0.9, 1.1])
    p.add_argument("--latency", type=float, default=Config().one_way_latency)
    p.add_argument("--gossip", type=float, default=Config().gossip_period)
    p.add_argument("--out", default="results.csv")
    args = p.parse_args()

    rows = []
    for load in args.loads:
        cfg = replace(Config(), load=load, one_way_latency=args.latency,
                      gossip_period=args.gossip)
        for protocol in PROTOCOLS:
            for seed in range(args.seeds):
                r = simulate(cfg, protocol, seed)
                rows.append({
                    "load": load, "protocol": protocol, "seed": seed,
                    "workflows": r.workflows, "placed": r.placed,
                    "placed_pct": r.placed_pct,
                    "half_started_pct": r.half_started_pct,
                    "wasted_pct": r.wasted_pct,
                    "median_start": r.median_start, "p95_start": r.p95_start,
                    "attempts_per_wf": r.attempts / r.workflows,
                    "lease_expired": r.lease_expired,
                })

    with open(Path(__file__).with_name(args.out), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    print(f"latency {args.latency * 1000:.0f} ms one way, gossip every {args.gossip:g} s, "
          f"{args.seeds} seeds; mean (min-max) over seeds\n")
    print("| load | protocol | " + " | ".join(label for _, label in METRICS) + " |")
    print("|---" * (len(METRICS) + 2) + "|")
    for load in args.loads:
        for protocol in PROTOCOLS:
            sel = [r for r in rows if r["load"] == load and r["protocol"] == protocol]
            cells = []
            for key, _ in METRICS:
                vals = [r[key] for r in sel]
                fmt = "{:.3f}" if "start" in key else "{:.2f}" if key == "attempts_per_wf" else "{:.1f}"
                cells.append(f"{fmt.format(statistics.mean(vals))} "
                             f"({fmt.format(min(vals))}-{fmt.format(max(vals))})")
            print(f"| {load} | {protocol} | " + " | ".join(cells) + " |")
    expired = sum(r["lease_expired"] for r in rows)
    if expired:
        print(f"\nWARNING: {expired} reservations expired before commit")


if __name__ == "__main__":
    main()
