"""Summarize sweep results: latency per run, and bytes per job from the logs.

Usage: python3 analyze.py results/main results/branch ...

A run's bytes are the usage of every function execution logged during the
run, except the driver's own (bench:run, bench:getJob, bench:recordEnqueue),
divided by the jobs it ran (samples + 1 warm-up). Nested calls (the
component's enqueue inside bench:enqueue, onComplete inside complete) are
counted in their parent's usage, not logged separately.
"""

import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

HARNESS = {"bench:run", "bench:getJob", "bench:recordEnqueue"}
FIELDS = {
    "dbRead": "databaseReadBytes",
    "dbWrite": "databaseWriteBytes",
    "fileRead": "storageReadBytes",
    "fileWrite": "storageWriteBytes",
}


def load_logs(directory: Path):
    rows = []
    for line in (directory / "logs.jsonl").read_text().splitlines():
        if line.startswith("{"):
            row = json.loads(line)
            if row.get("kind") == "Completion":
                rows.append(row)
    return rows


def load_runs(directory: Path):
    runs = {}
    for path in sorted(directory.glob("*.json")):
        text = path.read_text().strip()
        if not text.startswith("{"):
            runs[path.stem] = {"failed": (directory / f"{path.stem}.err").read_text()}
            continue
        runs[path.stem] = json.loads(text)
    return runs


def pct(values, p):
    if not values:
        return None
    values = sorted(values)
    return values[min(len(values) - 1, int(round(p * (len(values) - 1))))]


def summarize(directory: Path):
    logs = load_logs(directory)
    out = {}
    for name, run in load_runs(directory).items():
        if "samples" not in run:
            out[name] = {"error": run.get("failed", "")[-300:]}
            continue
        samples = run["samples"]
        jobs = len(samples) + 1 if samples else 0
        usage = defaultdict(float)
        by_fn = defaultdict(lambda: defaultdict(float))
        start, end = run["startedAt"] / 1000, run["endedAt"] / 1000
        for row in logs:
            if not (start <= row["executionTimestamp"] <= end + 1):
                continue
            if row["componentPath"] is None and row["identifier"] in HARNESS:
                continue
            fn = f"{row['componentPath'] or 'app'}:{row['identifier']}"
            for key, field in FIELDS.items():
                value = row["usageStats"].get(field, 0)
                usage[key] += value
                by_fn[fn][key] += value
            by_fn[fn]["calls"] += 1
        summary = {"n": len(samples), "errors": run["errors"]}
        for metric in ("enqueueMs", "startMs", "finishMs"):
            values = [s[metric] for s in samples]
            summary[metric] = (
                (statistics.median(values), pct(values, 0.9)) if values else None
            )
        if jobs:
            summary["bytes"] = {k: v / jobs for k, v in usage.items()}
            summary["byFn"] = {
                fn: {k: v / jobs for k, v in u.items()} for fn, u in by_fn.items()
            }
        out[name] = summary
    return out


def fmt_ms(pair):
    return "—" if pair is None else f"{pair[0]:.0f} / {pair[1]:.0f}"


def fmt_bytes(n):
    if n is None:
        return "—"
    if n >= 1 << 20:
        return f"{n / (1 << 20):.2f} MiB"
    if n >= 1024:
        return f"{n / 1024:.0f} KiB"
    return f"{n:.0f} B"


def size_label(size):
    return {
        102400: "100 KiB",
        1000000: "1,000,000 B",
        1048576: "1 MiB",
        2097152: "2 MiB",
        8388608: "8 MiB",
        15728640: "15 MiB",
    }.get(size, str(size))


def main():
    labels = [Path(a) for a in sys.argv[1:]]
    results = {label.name: summarize(label) for label in labels}
    names = sorted(
        {n for r in results.values() for n in r},
        key=lambda n: (n.split("-")[0], n.split("-")[1], int(n.split("-")[2])),
    )
    print("Latency, median / p90 ms. Bytes are per job.\n")
    header = "| run | build | n | enqueue | start | finish | db read | db write | file read | file write |"
    print(header)
    print("|---" * (header.count("|") - 1) + "|")
    for name in names:
        what, kind, size = name.split("-")
        label = f"{what} {kind} {size_label(int(size))}"
        for build, result in results.items():
            r = result.get(name)
            if r is None:
                continue
            if "error" in r or not r.get("n"):
                err = r.get("error") or "; ".join(r.get("errors", []))
                err = err.replace("\n", " ").replace("|", "/")[:160]
                print(f"| {label} | {build} | 0 | fails: {err} | | | | | | |")
                continue
            b = r["bytes"]
            print(
                f"| {label} | {build} | {r['n']} | {fmt_ms(r['enqueueMs'])} | "
                f"{fmt_ms(r['startMs'])} | {fmt_ms(r['finishMs'])} | "
                f"{fmt_bytes(b['dbRead'])} | {fmt_bytes(b['dbWrite'])} | "
                f"{fmt_bytes(b['fileRead'])} | {fmt_bytes(b['fileWrite'])} |"
            )
    with open(Path("results") / "summary.json", "w") as f:
        json.dump(results, f, indent=1, default=str)


if __name__ == "__main__":
    main()
