"""Build once, run each sample in a fresh process and emit one JSON report."""

import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
from pathlib import Path


def output(*command):
    return subprocess.check_output(command, text=True).strip()


def build():
    messages = output("cargo", "build", "--release", "--locked", "--example",
                      "performance", "--message-format=json-render-diagnostics")
    return next(Path(message["executable"]) for message in map(json.loads, messages.splitlines())
                if message.get("executable") and message["target"]["name"] == "performance")


def sample(binary, case, count):
    # The worker writes only three numbers. Reap it directly for per-process RSS.
    with subprocess.Popen([binary, case, str(count)], stdout=subprocess.PIPE) as worker:
        _, status, usage = os.wait4(worker.pid, 0)
        worker.returncode = os.waitstatus_to_exitcode(status)
        if worker.returncode:
            raise subprocess.CalledProcessError(worker.returncode, worker.args)
        elapsed, pending, depth = map(int, worker.stdout.read().split())
    result = {"elapsed": elapsed, "throughput": count * 1e9 / elapsed}
    if case in ("drain", "slow"):
        result.update(pending_sends=pending, peak_depth=depth)
    scale = {"darwin": 1, "linux": 1024}.get(sys.platform)
    if scale and usage.ru_maxrss:
        result["peak_rss"] = usage.ru_maxrss * scale
    return result


def summarize(rows):
    metrics = {}
    for key in rows[0]:
        if all(key in row for row in rows):
            values = [row[key] for row in rows]
            metrics[key] = {"samples": values, "median": statistics.median(values)}
    return metrics


def main():
    count = int(os.getenv("VINES_EVENTS", "1000000"))
    repeats = int(os.getenv("VINES_SAMPLES", "7"))
    if not 65 <= count <= 2**32 - 1 or repeats < 1:
        sys.exit("VINES_EVENTS must be 65..4294967295 and VINES_SAMPLES must be positive")
    binary = build()
    cases = {name: [] for name in ("plain", "map4", "drain", "slow")}
    for index in range(repeats):
        for name in (reversed(cases) if index % 2 else cases):
            cases[name].append(sample(binary, name, count))
    costs = [{"incremental_map_cost": (mapped["elapsed"] - plain["elapsed"]) / (4 * count)}
             for plain, mapped in zip(cases["plain"], cases["map4"])]
    print(json.dumps({
        "build": {"revision": output("git", "rev-parse", "HEAD"),
                  "dirty": bool(output("git", "status", "--porcelain")),
                  "sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
                  "rustc": output("rustc", "-Vv"), "platform": platform.platform(),
                  "profile": "release"},
        "workload": {"events": count, "samples": repeats, "payload": "sequential u64",
                     "plain": "futures stream sum", "map4": "four Vines increments then sum",
                     "drain": "one eager lossless StopProducer reader, capacity 64",
                     "slow": "same reader yielding after each event"},
        "units": {"elapsed": "ns", "throughput": "events/s", "peak_rss": "bytes",
                  "pending_sends": "emits pending on first poll", "peak_depth": "events",
                  "incremental_map_cost": "ns/event/operator"},
        "results": {name: summarize(rows) for name, rows in cases.items()},
        "paired": summarize(costs),
        "limitations": [
            "Single-thread Tokio. Transfer includes setup, validation and teardown, excluding runtime startup.",
            "Yielding models scheduling pressure only. Pending counts include any scheduler stalls.",
            "Paired (map4 - plain) / (4 * events) includes arithmetic and optimization barriers. Noise can make it negative.",
            "RSS includes the whole fresh worker, available only with nonzero macOS or Linux wait4 data."
        ],
    }, indent=2))


if __name__ == "__main__":
    main()
