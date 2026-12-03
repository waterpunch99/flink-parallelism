"""Validate the Kafka source, Flink graph and sink with a finite replay."""
import argparse
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
import fcntl
import json
import signal
import time

from e2_controls import graph_controls
from run import JAVA, LOCK_ROOT, Run, raise_abort, save
from analyze import rows, metric

VARIANTS = "ABCD"


def topology(variant):
    stages = [("Source: kafka-source", 4), ("parse", 4)]
    strategies = ["FORWARD"]
    if variant in "AB":
        stages.append(("keyed-window", 2 if variant == "A" else 4))
        strategies.append("HASH")
    else:
        salted = variant == "C"
        stages.extend([("salted-partial" if salted else "local-partial", 4), ("global-merge", 2)])
        strategies.extend(["HASH" if salted else "FORWARD", "HASH"])
    stages.extend([("kafka-sink: Writer", 1), ("kafka-sink: Committer", 1)])
    strategies.extend(["REBALANCE", "FORWARD"])
    return ([(name, p, 128) for name, p in stages],
            {(a[0], b[0], strategy, "pipelined_bounded") for a, b, strategy in zip(stages, stages[1:], strategies)})


def fixture():
    data = []
    offsets = [0] * 8

    def put(stage, part, key, timestamp, value):
        event_id = offsets[part] * 8 + part
        data.append((stage, event_id, key, timestamp, value))
        offsets[part] += 1

    for part in range(7):
        # A uniform block followed by a hot block. Partition 7 stays empty until EOF.
        for i, stamp in enumerate([4999, 5000, 5001, 4998, 5000, 4999, 5001, 5000]):
            put("idle", part, i, stamp, i - part)
        for i in range(32):
            put("idle", part, 0, 5000, -i)
        if part != 6:
            put("idle", part, 1, 12000, 2)
    for part in range(6):
        put("straggler", part, 0, 4998, -90)
    put("resume", 6, 1, 12000, 2)
    for part in range(7):
        put("finish", part, 0, 4999, -99)
        put("finish", part, 7, 30001, part)
    return data, offsets


def checksum(value, rounds):
    mask = (1 << 64) - 1
    x = value
    for _ in range(rounds):
        x = (x + 0x9e3779b97f4a7c15) & mask
        x = ((x ^ (x >> 30)) * 0xbf58476d1ce4e5b9) & mask
        x = ((x ^ (x >> 27)) * 0x94d049bb133111eb) & mask
        x ^= x >> 31
    return x & 65535


def oracle(data, rounds):
    totals = defaultdict(lambda: [0, 0, 0])
    for stage, _, key, ts, value in data:
        if stage == "finish" and ts < 10000:
            continue
        start = ts // 5000 * 5000
        cell = totals[key, start, start + 5000]
        cell[0] += 1
        cell[1] += value
        cell[2] += checksum(value, rounds)
    return dict(totals)


def event_counts(raw):
    return [row for pattern in ("event-counts-*.csv", "merge-counts-*.csv")
            for path in sorted(raw.glob(pattern)) for row in rows(path)]


class Replay(Run):
    def probe(self, stage, expected_wm, expected_applied):
        end = time.monotonic() + 22
        samples = []
        while time.monotonic() < end:
            subs = [self.metric_read(path) for path, task in self.subtasks.items()
                    if task["vertex"] in ("global-merge", "keyed-window", "salted-partial", "local-partial")]
            meters = [(task["vertex"], task["subtask"], metric(task["values"], "currentInputWatermark"),
                       metric(task["values"], "rawApplied"), metric(task["values"], "deferredApplied")) for task in subs]
            samples.append(dict(wall_ms=time.time_ns() // 1000000, meters=meters))
            window_closers = [wm for name, _, wm, _, _ in meters if name in ("global-merge", "keyed-window")]
            applied = sum((raw or 0) + (deferred or 0) for _, _, _, raw, deferred in meters)
            if all(wm == expected_wm for wm in window_closers) and applied == expected_applied:
                break
            time.sleep(.5)
        else:
            save(self.raw / (stage + "-progress.json"), samples)
            raise RuntimeError(f"{stage} watermark/application barrier failed: {meters}")
        save(self.raw / (stage + "-progress.json"), samples)

    def check_fixture(self):
        data, self.fixture_stops = fixture()
        self.manifest["count"] = len(data)
        with (self.raw / "input.csv").open("x") as out:
            writer = csv.writer(out)
            writer.writerow(["stage", "id", "key", "timestamp", "value"])
            writer.writerows(data)
        self.preflight()
        self.start_stack()
        with ThreadPoolExecutor(max_workers=8) as pool:
            self.start_job(pool)
        job = json.loads((self.raw / "job.json").read_text())
        if graph_controls(job) != topology(self.args.variant):
            raise ValueError("Fixture graph differs from E4 design")
        self.safety(dict(vm=__import__("environment").vm(LOCK_ROOT), windows=__import__("environment").windows(),
                         **{service: self.cgroup(service) for service in ("tm", "jm", "kafka", "client")}))
        cumulative = 0
        for stage in ("idle", "straggler", "resume", "finish"):
            result = self.in_service("client", *JAVA, "bench.FixtureIO", self.id, stage, timeout=15)
            self.save_text(stage + "-acks.csv", result)
            acks = rows(self.raw / (stage + "-acks.csv"))
            stage_ids = [row[1] for row in data if row[0] == stage]
            if [(int(r["id"]), int(r["partition"]), int(r["offset"])) for r in acks] != [
                    (i, i % 8, i // 8) for i in stage_ids]:
                raise ValueError("Fixture input ACK mismatch")
            cumulative += len(stage_ids)
            if stage != "finish":
                self.probe(stage, 10999 if stage == "resume" else 4000, cumulative)
        self.waiting(lambda: self.rest("/jobs/" + self.job_id)["state"] == "FINISHED", 25, "fixture drain")
        self.save_final_rest()
        self.save_text("output.csv", self.in_service("client", *JAVA, "bench.FixtureIO", self.id, "read", timeout=15))
        observed = rows(self.raw / "output.csv")
        actual = {(int(r["key"]), int(r["start"]), int(r["end"])): [int(r[k]) for k in ("count", "sum", "check")]
                  for r in observed}
        expected = oracle(data, self.args.rounds)
        with (self.raw / "expected.csv").open("x") as out:
            writer = csv.writer(out)
            writer.writerow(["key", "start", "end", "count", "sum", "check"])
            writer.writerows([*cell, *values] for cell, values in sorted(expected.items()))
        counts = event_counts(self.raw)
        result = dict(source=len(data), expected_keys_windows=len(expected), rows=len(observed),
                      duplicate=len(observed)-len(actual), missing=len(expected.keys()-actual.keys()),
                      extra=len(actual.keys()-expected.keys()), mismatch=sum(actual[k] != expected[k]
                      for k in actual.keys() & expected.keys()), late=sum(int(r["late"]) for r in counts),
                      applied=sum(int(r["applied"]) for r in counts), stops=self.fixture_stops)
        save(self.raw / "correctness.json", result)
        if (any(result[k] for k in ("duplicate", "missing", "extra", "mismatch")) or result["late"] != 7
                or result["applied"] != len(data) - 7 or any(int(r["key"]) % 8 != int(r["partition"]) for r in observed)):
            raise ValueError(f"Fixture mismatch: {result}")


def replay(variant):
    args = argparse.Namespace(phase="fixture", experiment="E4", mode="aggregate", scenario="e4-fixture-" + variant,
                              variant=variant, cpu=2, source_p=4, keyed_p=2 if variant == "A" else 4, sink_p=1,
                              rounds=32, latency_sample=1, payload=128, rate=1, warm=0, measure=1, tail=0,
                              key_audit=False)
    run = Replay(args)
    try:
        run.check_fixture()
        run.manifest.update(benchmark_state="FIXTURE_PASS", reasons=[])
    except Exception as exc:
        run.manifest["reasons"] = [str(exc)]
        if getattr(exc, "stderr", None):
            run.save_text("command-error.log", exc.stderr)
        raise
    finally:
        run.finish()
        print(run.id, variant, run.manifest["benchmark_state"], run.manifest["reasons"], flush=True)
    if run.manifest["cleanup"]:
        raise RuntimeError("Incomplete fixture cleanup")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("variants", nargs="?", default=VARIANTS)
    variants = parser.parse_args().variants
    signal.signal(signal.SIGTERM, lambda *_: raise_abort())
    with (LOCK_ROOT / ".lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        for variant in variants:
            if variant not in VARIANTS:
                raise ValueError("Expected A/B/C/D")
            replay(variant)
