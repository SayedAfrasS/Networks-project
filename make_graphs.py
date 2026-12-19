import csv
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
                        "cwnd": float(row["final_cwnd_bytes"]),
                        "risk": float(row["final_risk"]),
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


def main():
    path = choose_input()

    if path is None:
        print("No experiment CSV with usable rows found.")
        print("Looked for:", ", ".join(CANDIDATES))
        sys.exit(1)

    print("Reading", path, "...")

    rows = parse_rows(path)

    agg = defaultdict(lambda: defaultdict(list))

    for row in rows:
        for metric, value in row.items():
            if metric == "group":
                continue
            agg[row["group"]][metric].append(value)

    out = []

    for group in sorted(agg):
        out.append(
            {
                "label": group,
                "success_percent": round(mean(agg[group]["success_percent"]), 3),
                "avg_rtt_ms": round(mean(agg[group]["rtt_ms"]), 3),
                "retransmits": round(sum(agg[group]["retransmits"]), 0),
                "losses": round(sum(agg[group]["losses"]), 0),
                "avg_duration_ms": round(mean(agg[group]["duration_ms"]), 3),
                "avg_cwnd": round(mean(agg[group]["cwnd"]), 3),
                "avg_risk": round(mean(agg[group]["risk"]), 3),
            }
        )

    fieldnames = [
        "label",
        "success_percent",
        "avg_rtt_ms",
        "retransmits",
        "losses",
        "avg_duration_ms",
        "avg_cwnd",
        "avg_risk",
    ]

    with Path("graph_data.csv").open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(out)

    print("Wrote graph_data.csv")

    try:
        import matplotlib.pyplot as plt
    except ImportError:
        print()
        print("matplotlib is not installed, so PNG graphs were skipped.")
        print("Install with:  python -m pip install matplotlib")
        return

    labels = [r["label"] for r in out]

    charts = [
        ("success_rate.png", "Success Rate", "Success Percent", "success_percent"),
        ("avg_rtt.png", "Average RTT", "RTT ms", "avg_rtt_ms"),
        ("retransmits.png", "Retransmissions", "Retransmit Count", "retransmits"),
        ("losses.png", "Losses", "Loss Count", "losses"),
        ("duration.png", "Average Duration", "Duration ms", "avg_duration_ms"),
        ("final_risk.png", "Average Final Risk", "Risk", "avg_risk"),
    ]

    for filename, title, ylabel, key in charts:
        values = [r[key] for r in out]

        plt.figure(figsize=(13, 5))
        plt.bar(labels, values)
        plt.title(title)
        plt.ylabel(ylabel)
        plt.xticks(rotation=45, ha="right")
        plt.tight_layout()
        plt.savefig(filename, dpi=200)
        plt.close()

        print("Wrote", filename)


if __name__ == "__main__":
    main()