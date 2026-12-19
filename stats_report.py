import csv
import math
import sys
from collections import defaultdict
from pathlib import Path

CANDIDATES = [
    "experiment_results.csv",
    "experiment_results_client.csv",
    "experiment_results_server.csv",
]


def scenario_label(emulator):
    prefix = "multipath" if "multipath=on" in emulator else "single"

    if "loss=0.0%" in emulator:
        return prefix + " good"
    if "loss=20.0%" in emulator:
        return prefix + " lossy"
    if "loss=35.0%" in emulator:
        return prefix + " bad"

    return prefix + " unknown"


def parse_rows(path):
    rows = []

    with path.open(newline="", encoding="utf-8-sig") as file:
        for row in csv.DictReader(file):
            try:
                reliable = int(row["sent_important"]) + int(row["sent_guaranteed"])
                acks = int(row["acks"])

                success = (acks / reliable * 100.0) if reliable > 0 else 0.0

                rows.append(
                    {
                        "group": row["controller"] + " / " + scenario_label(row["emulator"]),
                        "success_percent": success,
                        "rtt_ms": float(row["rtt_avg_us"]) / 1000.0,
                        "retransmits": float(row["retransmits"]),
                        "losses": float(row["losses"]),
                        "duration_ms": float(row["duration_ms"]),
                    }
                )
            except (KeyError, ValueError, TypeError):
                continue

    return rows


def choose_input():
    if len(sys.argv) > 1:
        path = Path(sys.argv[1])

        if not path.exists():
            print("File not found:", path)
            sys.exit(1)

        return path

    for name in CANDIDATES:
        path = Path(name)

        if path.exists() and parse_rows(path):
            return path

    return None


def mean(values):
    return sum(values) / len(values) if values else 0.0


def stdev(values):
    if len(values) < 2:
        return 0.0

    m = mean(values)
    return math.sqrt(sum((x - m) ** 2 for x in values) / (len(values) - 1))


def ci95(values):
    if not values:
        return 0.0

    return 1.96 * stdev(values) / math.sqrt(len(values))


def main():
    path = choose_input()

    if path is None:
        print("No experiment CSV with usable rows found.")
        print("Looked for:", ", ".join(CANDIDATES))
        sys.exit(1)

    print("Reading", path, "...")

    groups = defaultdict(lambda: defaultdict(list))

    for row in parse_rows(path):
        for metric, value in row.items():
            if metric == "group":
                continue
            groups[row["group"]][metric].append(value)

    out_rows = []

    for group in sorted(groups):
        for metric in sorted(groups[group]):
            values = groups[group][metric]

            out_rows.append(
                {
                    "group": group,
                    "metric": metric,
                    "n": len(values),
                    "mean": round(mean(values), 3),
                    "std": round(stdev(values), 3),
                    "min": round(min(values), 3),
                    "max": round(max(values), 3),
                    "ci95": round(ci95(values), 3),
                }
            )

    with Path("stats_report.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=["group", "metric", "n", "mean", "std", "min", "max", "ci95"],
        )
        writer.writeheader()
        writer.writerows(out_rows)

    print("Wrote stats_report.csv")

    current = None

    for r in out_rows:
        if r["group"] != current:
            current = r["group"]
            print()
            print(current)

        print(
            "  {}: n={} mean={} std={} ci95={} min={} max={}".format(
                r["metric"],
                r["n"],
                r["mean"],
                r["std"],
                r["ci95"],
                r["min"],
                r["max"],
            )
        )


if __name__ == "__main__":
    main()