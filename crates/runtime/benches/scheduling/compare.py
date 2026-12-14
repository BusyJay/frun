"""Summarize one scheduling CSV without pooling different traces or engines."""

import argparse
import csv
import statistics
import sys
from collections import defaultdict


def dominates(left, right):
    # All coordinates are costs. Exact ties retain both configurations.
    return all(a <= b for a, b in zip(left, right)) and left != right


def read_runs(stream):
    groups = defaultdict(lambda: defaultdict(lambda: defaultdict(dict)))
    for row in csv.DictReader(stream):
        key = row["case"], row["engine"]
        run = groups[key][row["policy"]][int(row["run"])]
        name = row["class"]
        if name in run or None in row or None in row.values():
            raise ValueError(f"duplicate or malformed row for {key}")
        run[name] = row
    if not groups:
        raise ValueError("empty CSV")
    return groups


def signature(run):
    fields = ("clock", "workers", "duration_ms", "load_pct", "bulk_pct", "share_pct",
              "limit", "rounds_per_us", "offered", "slo_us", "work_us",
              "slice_us", "parts")
    return {name: tuple(row[k] for k in fields) for name, row in run.items()}


def summarize(policies, require_slo, max_reject):
    reference = next(iter(policies.values()))
    expected = signature(next(iter(reference.values())))
    points, stats = {}, {}
    for policy, runs in policies.items():
        if runs.keys() != reference.keys() or any(
                signature(run) != expected for run in runs.values()):
            raise ValueError("inconsistent runs or workloads, compare one invocation at a time")
        costs = []
        values = []
        eligible = True
        for name in ("short", "bulk"):
            if name not in expected:
                values.extend([""] * 5)
                continue
            rows = [run[name] for run in runs.values()]
            tails = [float(r["response_p99_us"]) for r in rows]
            rejected = max(100 * int(r["rejected"]) / int(r["offered"]) for r in rows)
            goodput = statistics.median(float(r["goodput"]) for r in rows)
            if rejected > max_reject or (require_slo and max(tails) > float(rows[0]["slo_us"])):
                eligible = False
            costs.extend([statistics.median(tails), -goodput, rejected])
            values.extend([min(tails), statistics.median(tails), max(tails), goodput, rejected])
        if eligible:
            points[policy] = costs
        stats[policy] = values

    for policy, values in stats.items():
        if policy not in points:
            status = "excluded"
        elif any(dominates(other, points[policy]) for other in points.values()):
            status = "dominated"
        else:
            status = "frontier"
        yield [policy, len(reference), status, *values]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("csv_file", type=argparse.FileType("r"))
    parser.add_argument("--require-slo", action="store_true",
                        help="require response p99 within the class SLO on every run")
    parser.add_argument("--max-reject-pct", type=float, default=0)
    args = parser.parse_args()
    if not 0 <= args.max_reject_pct <= 100:
        parser.error("invalid reject percentage")
    writer = csv.writer(sys.stdout, lineterminator="\n")
    metrics = ("p99_min_us", "p99_median_us", "p99_max_us", "median_goodput", "max_reject_pct")
    writer.writerow(["case", "engine", "policy", "runs", "status"] +
                    [f"{c}_{m}" for c in ("short", "bulk") for m in metrics])
    for (case, engine), policies in read_runs(args.csv_file).items():
        for row in summarize(policies, args.require_slo, args.max_reject_pct):
            writer.writerow([case, engine, *row])


if __name__ == "__main__":
    main()
