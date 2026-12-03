"""Regenerate summaries and charts from a sealed run."""
import argparse
from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
import csv
import hashlib
from html import escape
from itertools import accumulate
import json
import math
import os
from pathlib import Path
import re
from statistics import mean, pstdev

from environment import fields
from run import ARCHIVED_EXPERIMENTS


def rows(path):
    if not path.exists():
        return []
    with path.open() as source:
        return list(csv.DictReader(source))


def number(value):
    if value is None:
        return None
    try:
        result = int(value)
    except (ValueError, TypeError):
        try:
            result = float(value)
        except (ValueError, TypeError):
            return None
    return result if math.isfinite(result) else None


def vector(value):
    return [int(item) for item in value.split(";")]


def metric(values, name):
    if name in values:
        return number(values[name])
    matches = [number(value) for key, value in values.items() if key.endswith("." + name)]
    return matches[0] if len(matches) == 1 else None


def total(values):
    return None if not values or None in values else sum(values)


def percentile(values, percentile):
    position = math.ceil(len(values) * percentile / 100) - 1
    return sorted(values)[max(0, position)] if values else None


def distribution(values):
    return {"n": len(values)} | {f"p{p}": percentile(values, p) for p in (50, 95, 99)}


def correctness(mode, expected, observed, driver, count):
    if not driver:
        return dict(pass_=False, reason="No completed Kafka driver")
    acknowledged = sum(int(driver[key]) for key in ("ack_warm", "ack_measure", "ack_tail", "ack_after"))
    ack_ok = acknowledged == count == int(driver["attempted"]) and int(driver["failed"]) == 0
    if mode == "producer":
        return dict(pass_=ack_ok, acknowledged=acknowledged)
    if mode == "relay":
        relay_errors = int(driver["relay_errors"])
        seen = int(driver["output_rows"])
        return dict(pass_=ack_ok and relay_errors == 0 and seen == count, acknowledged=acknowledged,
                    relay_errors=relay_errors, output_rows=seen)
    columns = ("count", "sum", "check")
    target = {}
    for row in expected:
        key = int(row["key"]), int(row["start_ms"])
        target[key] = tuple(int(row[name]) for name in columns)
    duplicate_expected = len(expected) - len(target)
    actual = {}
    duplicate = 0
    bad_window_or_partition = 0
    for row in observed:
        key = int(row["key"]), int(row["start_ms"])
        if key[1] % 5000 or int(row["end_ms"]) != key[1] + 5000 or int(row["partition"]) != key[0] % 8:
            bad_window_or_partition += 1
        if key in actual:
            duplicate += 1
            continue
        actual[key] = tuple(int(row[name]) for name in columns)
    missing = target.keys() - actual.keys()
    extra = actual.keys() - target.keys()
    mismatch = [key for key in target.keys() & actual.keys() if target[key] != actual[key]]
    reflected = sum(value[0] for value in actual.values())
    passed = (ack_ok and not (duplicate_expected or duplicate or bad_window_or_partition or missing or extra or mismatch)
              and count == reflected == int(driver["visible_events"])
              and len(observed) == int(driver["output_rows"]))
    return dict(pass_=passed, acknowledged=acknowledged, reflected=reflected, output_rows=len(observed),
                unique_rows=len(actual), duplicate_rows=duplicate, missing=len(missing), extra=len(extra),
                duplicate_expected_rows=duplicate_expected, bad_window_or_partition=bad_window_or_partition,
                mismatch=len(mismatch), missing_examples=sorted(missing)[:5], extra_examples=sorted(extra)[:5],
                mismatch_examples=[dict(key=key, expected=target[key], actual=actual[key])
                                   for key in sorted(mismatch)[:5]])


def partition_lags(ends, offsets, *, read):
    if len(ends) != 8 or len(offsets) != 8:
        return [None] * 8
    return [None if offset is None or offset < -1 or (offset == -1 and not read)
            else end - (offset + int(read)) for end, offset in zip(ends, offsets)]


def regression(points):
    if len(points) < 2:
        return None
    centered_x = mean(x for x, _ in points)
    centered_y = mean(y for _, y in points)
    denominator = sum((x - centered_x) ** 2 for x, _ in points)
    return (sum((x - centered_x) * (y - centered_y) for x, y in points) / denominator
            if denominator else None)


def trend(samples, key, span):
    points = [(row["t_s"], row[key]) for row in samples if row[key] is not None]
    if not points:
        return dict(slope=None, growth=None, n=0)
    segment = min(60, span / 3)
    initial = [value for t, value in points if t <= segment]
    later = [value for t, value in points if t >= span - segment]
    return dict(slope=regression(points), growth=mean(later) - mean(initial) if initial and later else None,
                n=len(points))


def delta(first, last):
    return None if first is None or last is None or last < first else last - first


def interpolate(series, key, boundary):
    points = [(row["t_s"], row[key]) for row in series if row[key] is not None]
    before = next(((t, value) for t, value in reversed(points) if t <= boundary), None)
    after = next(((t, value) for t, value in points if t >= boundary), None)
    nearest = min(points, key=lambda point: abs(point[0] - boundary), default=None)
    if nearest is None or abs(nearest[0] - boundary) > 2.5:
        return None
    if before is None or after is None or before[0] == after[0]:
        return nearest[1]
    if after[0] - before[0] > 15:
        return None
    fraction = (boundary - before[0]) / (after[0] - before[0])
    return before[1] + fraction * (after[1] - before[1])


def counter_delta(series, key, duration):
    points = [row for row in series if row.get(key) is not None]
    first = max((i for i, row in enumerate(points) if row["t_s"] <= 0), default=0)
    last = next((i for i, row in enumerate(points) if row["t_s"] >= duration), len(points) - 1)
    window = points[first:last + 1]
    if any(a[key] > b[key] for a, b in zip(window, window[1:])):
        return None
    return delta(*(interpolate(window, key, boundary) for boundary in (0, duration)))


def cgroup_series(samples, role, start):
    return [dict(t_s=(int(group["wall_ms"]) - start) / 1000, **fields(group["cpu.stat"]))
            for sample in samples if "cpu.stat" in (group := sample.get(role, {}))]


def sample_series(samples, kafka, phase, mode, observed, expected):
    series = []
    subtasks = []
    ends = Counter()
    for row in expected:
        ends[int(row["start_ms"]) + 5_000] += int(row["count"])
    expected_windows = sorted(ends)
    expected_prefix = [0, *accumulate(ends[end] for end in expected_windows)]
    by_window = defaultdict(list)
    for row in observed:
        by_window[int(row["end_ms"])].append((int(row["visible_ms"]), int(row["count"])))
    visibility = {}
    for end, events in by_window.items():
        times, counts = zip(*sorted(events))
        visibility[end] = times, [0, *accumulate(counts)]
    kafka_times = [int(row["wall_ms"]) for row in kafka]
    for snap in samples:
        marker = next((number(value) for endpoint, subtask in snap.items() if "/subtasks/" in endpoint
                       for key, value in subtask.get("values", {}).items() if key.endswith(".metricSnapshotMs")), None)
        reported = snap.get("metric_snapshot_ms") or marker
        fresh = reported is not None and -950 <= reported - snap["wall_ms"] <= 2400
        wall = reported if fresh else snap["wall_ms"]
        instant = (wall - phase["warm_until"]) / 1000
        admin = min(kafka, key=lambda row: abs(int(row["wall_ms"]) - wall), default=None)
        if admin is None or abs(int(admin["wall_ms"]) - wall) > 2000:
            admin = {}
        after = bisect_left(kafka_times, wall)
        bracket = kafka[after - 1:after + 1] if 0 < after < len(kafka) else []

        def aligned(field):
            if not admin:
                return None
            if len(bracket) != 2:
                return vector(admin[field])
            first, last = (int(row["wall_ms"]) for row in bracket)
            if last <= first or last - first > 2500:
                return vector(admin[field])
            fraction = (wall - first) / (last - first)
            return [left + fraction * (right - left) for left, right in
                    zip(vector(bracket[0][field]), vector(bracket[1][field]))]
        offsets = [None] * 8
        source = []
        applied = []
        late = []
        windows = []
        busy = []
        backpressure = []
        sink_input = []
        state = snap.get("job", {})
        count_subtasks = sum(vertex["parallelism"] for vertex in state.get("vertices", []))
        complete_tasks = 0
        for endpoint, subtask in snap.items():
            if "/subtasks/" not in endpoint or "values" not in subtask:
                continue
            name = subtask["vertex"]
            values = subtask["values"]
            record = dict(t_s=instant, wall_ms=subtask["wall_ms"], vertex=name,
                          subtask=subtask["subtask"])
            for col, label in (("busy_ms_s", "busyTimeMsPerSecond"), ("idle_ms_s", "idleTimeMsPerSecond"),
                               ("bp_ms_s", "backPressuredTimeMsPerSecond"), ("records_in", "numRecordsIn"),
                               ("records_out", "numRecordsOut"), ("local_bytes", "Shuffle.Netty.Input.numBytesInLocal"),
                               ("remote_bytes", "Shuffle.Netty.Input.numBytesInRemote"), ("raw_applied", "rawApplied"),
                               ("late", "lateDropped"), ("active_key_windows", "activeKeyWindows"),
                               ("watermark", "currentInputWatermark")):
                record[col] = metric(values, label)
            complete_tasks += all(record[col] is not None for col in
                                  ("busy_ms_s", "idle_ms_s", "bp_ms_s", "records_in", "records_out",
                                   "local_bytes", "remote_bytes"))
            if "kafka-source" in name:
                source.append(record["records_out"])
                for key, value in values.items():
                    if match := re.search(r"-in\.partition\.([0-7])\.currentOffset$", key):
                        part = int(match[1])
                        offsets[part] = number(value)
            elif name in ("keyed-window", "relay", "salted-partial", "local-partial"):
                applied.append(record["raw_applied"])
                late.append(record["late"])
                windows.append(record["active_key_windows"])
                busy.append(record["busy_ms_s"])
                backpressure.append(record["bp_ms_s"])
            elif name == "global-merge":
                applied.append(metric(values, "deferredApplied"))
                late.append(record["late"])
                windows.append(record["active_key_windows"])
            elif name == "kafka-sink: Writer":
                sink_input.append(record["records_in"])
            subtasks.append(record)
        current = dict(t_s=instant, wall_ms=wall, requested_ms=snap["wall_ms"], mono_ns=snap["mono_ns"],
                       wall_cost_ms=snap["end_wall_ms"] - snap["wall_ms"],
                       source=total(source), applied=total(applied), late=total(late),
                       active_key_windows=total(windows), sink_input=total(sink_input),
                       job_state=state.get("state"), clock_fresh=fresh,
                       subtask_coverage=complete_tasks == count_subtasks > 0)
        for field in ("jm", "tm", "kafka", "client"):
            data = snap.get(field, {})
            cpu = fields(data.get("cpu.stat", ""))
            current[field + "_usage_usec"] = cpu.get("usage_usec")
            current[field + "_throttled_usec"] = cpu.get("throttled_usec")
            current[field + "_nr_throttled"] = cpu.get("nr_throttled")
            current[field + "_quota"] = data.get("cpu.max")
            current[field + "_memory_b"] = number(data.get("memory.current", "").rstrip(";"))
        current["collector_cpu_s"] = snap["vm"]["collector"]["cpu_seconds"]
        current["collector_max_rss_kib"] = snap["vm"]["collector"]["max_rss_kib"]
        current["vm_available_b"] = snap["vm"]["memory"]["MemAvailable"]
        current["windows_available_b"] = snap["windows"].get("available")
        vm_ticks = snap["vm"]["cpu_ticks"]
        current["vm_busy_ticks"] = sum(vm_ticks[i] for i in (0, 1, 2, 5, 6, 7))
        current["busy_mean_ms_s"] = mean(busy) if total(busy) is not None else None
        current["busy_max_ms_s"] = max(busy) if total(busy) is not None else None
        average = current["busy_mean_ms_s"]
        current["busy_max_mean"] = max(busy) / average if average else None
        current["busy_cv"] = pstdev(busy) / average if average else None
        current["bp_max_ms_s"] = max(backpressure) if total(backpressure) is not None else None
        ack = sum(aligned("acks")) if admin else None
        applied_count = current["applied"]
        current["ack"] = ack
        current["ack_minus_applied"] = ack - applied_count if ack is not None and applied_count is not None else None
        current["output_rows"] = number(admin.get("output_rows"))
        current["visible_events"] = number(admin.get("visible_events"))
        current["sample_alignment_ms"] = int(admin["wall_ms"]) - wall if admin else None
        current["ack_minus_visible"] = (ack - current["visible_events"]
                                        if ack is not None and current["visible_events"] is not None else None)
        for field in ("attempted", "failed", "retry_total", "buffer_wait_ns", "producer_thread_ns",
                      "observer_thread_ns"):
            current[field] = number(admin.get(field))
        if admin and mode != "producer":
            end, commit = vector(admin["leo"]), vector(admin["commit"])
            current["read_lag"] = total(partition_lags(aligned("leo"), offsets, read=True))
            current["committed_lag"] = total(partition_lags(end, commit, read=False))
            for partition, (leo, read, committed) in enumerate(zip(end, offsets, commit)):
                current[f"p{partition}_leo"] = leo
                current[f"p{partition}_read_next"] = read + 1 if read is not None else None
                current[f"p{partition}_committed_next"] = committed if committed >= 0 else None
        else:
            current.update(read_lag=None, committed_lag=None)
        cutoff = wall - (phase["start"] - phase["epoch"]) - 3000
        closed_visible = sum(counts[bisect_right(times, wall)]
                             for end, (times, counts) in visibility.items() if end <= cutoff)
        current["closed_window_residual"] = (expected_prefix[bisect_right(expected_windows, cutoff)] - closed_visible
                                             if mode == "aggregate" and expected else None)
        series.append(current)
    for previous, current in zip(series, series[1:]):
        elapsed = (current["mono_ns"] - previous["mono_ns"]) / 1e9
        if elapsed <= 0:
            continue
        for key in ("ack", "source", "applied", "sink_input", "output_rows", "visible_events"):
            change = delta(previous[key], current[key])
            current[key + "_per_s"] = change / elapsed if change is not None else None
        for service in ("jm", "tm", "kafka", "client"):
            key = service + "_usage_usec"
            change = delta(previous[key], current[key])
            current[service + "_cpu_cores"] = change / 1e6 / elapsed if change is not None else None
        host_ticks = delta(previous["vm_busy_ticks"], current["vm_busy_ticks"])
        current["vm_cpu_cores"] = host_ticks / os.sysconf("SC_CLK_TCK") / elapsed if host_ticks is not None else None
    return series, subtasks


def write_csv(path, data):
    keys = list(dict.fromkeys(key for row in data for key in row))
    with path.open("w") as out:
        writer = csv.DictWriter(out, keys)
        writer.writeheader()
        writer.writerows(data)


def shuffle_summary(subtasks, duration):
    groups = {}
    for row in subtasks:
        groups.setdefault(row["vertex"], {}).setdefault(row["subtask"], []).append(row)
    result = {}
    for name, tasks in groups.items():
        result[name] = {}
        for key in ("local_bytes", "remote_bytes", "records_in"):
            values = [counter_delta(series, key, duration) for series in tasks.values()]
            result[name][key] = total(values)
    return result


def chart(path, run_id, config, series, duration):
    width, height = 900, 585
    panels = [("ACK / processing / visibility", "events/s", (("ack_per_s", "#0c7891"), ("applied_per_s", "#b3621d"),
               ("visible_events_per_s", "#635ba6"))),
              ("Read and committed lag / internal waiting", "events", (("read_lag", "#2268a2"),
               ("committed_lag", "#9d4b46"), ("ack_minus_applied", "#4e7c39"))),
              ("Container CPU", "CPU-seconds/s", (("tm_cpu_cores", "#b3621d"), ("kafka_cpu_cores", "#4e7c39"),
               ("client_cpu_cores", "#635ba6")))]
    svg = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img">',
           '<rect width="100%" height="100%" fill="#fff"/>',
           '<g fill="#152537" font-family="sans-serif" font-size="13">']
    label = f"{config['phase']} · {config['scenario']} · {run_id} · Ryzen 5600X / WSL2 · n=1"
    svg.append(f'<text x="42" y="24" font-size="17">{escape(label)}</text>')
    label = (f"{config['rate']} events/s target · P={config['source_p']}/{config['keyed_p']}/{config['sink_p']} "
             f"· TM quota {config['cpu']} · {config['rounds']} rounds · normal interval 0–{duration}s")
    svg.append(f'<text x="42" y="47">{escape(label)}</text>')
    for index, (title, unit, curves) in enumerate(panels):
        top = 85 + 160 * index
        x0, x1, bottom = 84, 863, top + 98
        data = [value for row in series if 0 <= row["t_s"] <= duration + .5
                for field, _ in curves if (value := row.get(field)) is not None]
        minimum, maximum = min([0, *data]), max([1, *data])
        svg.append(f'<text x="{x0}" y="{top - 8}">{title} ({unit})</text>')
        for step in (0, .5, 1):
            y = bottom - step * (bottom - top)
            value = minimum + step * (maximum - minimum)
            svg.append(f'<path d="M{x0},{y}H{x1}" stroke="#dbe3ea"/>')
            svg.append(f'<text x="{x0 - 8}" y="{y + 4}" text-anchor="end">{value:.3g}</text>')
        for offset, (field, color) in enumerate(curves):
            points = []
            segments = []
            for row in series:
                t = row["t_s"]
                if not 0 <= t <= duration + .5:
                    continue
                value = row.get(field)
                if value is None:
                    if points:
                        segments.append(points)
                        points = []
                    continue
                x = x0 + min(t, duration) / duration * (x1 - x0)
                y = bottom - (value - minimum) / (maximum - minimum) * (bottom - top)
                points.append(f"{x:.1f},{y:.1f}")
            if points:
                segments.append(points)
            for segment in segments:
                svg.append(f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{" ".join(segment)}"/>')
            svg.append(f'<text x="{x0 + offset * 221}" y="{bottom + 36}" fill="{color}">{field}</text>')
        for step in (0, .25, .5, .75, 1):
            svg.append(f'<text x="{x0 + step * (x1 - x0):.1f}" y="{bottom + 16}" text-anchor="middle">{duration * step:g}s</text>')
    svg.append("</g></svg>")
    path.write_text("\n".join(svg))


def analyze(directory, manifest):
    raw = directory / "raw"
    derived = directory / "derived"
    derived.mkdir(exist_ok=True)
    config = manifest["config"]
    if config.get("experiment") in ARCHIVED_EXPERIMENTS:
        config = config | {"experiment": ARCHIVED_EXPERIMENTS[config["experiment"]]}
    mode = config["mode"]
    phase = manifest["phases_ms"]
    duration = config["measure"]
    driver = next(iter(rows(raw / "driver-final.csv")), None)
    kafka = rows(raw / "kafka.csv")
    observed = rows(raw / "output.csv")
    expected = rows(raw / "expected.csv")
    samples = [json.loads(line) for line in (raw / "samples.jsonl").read_text().splitlines()]
    series, subtasks = sample_series(samples, kafka, phase, mode, observed, expected)
    correct = correctness(mode, expected, observed, driver, manifest["count"])
    final_job = raw / "final-job.json"
    if final_job.exists():
        job = json.loads(final_job.read_text())
        source = next(v for v in job["vertices"] if "kafka-source" in v["name"])["metrics"]
        correct["source_emitted"] = source["write-records"] if source["write-records-complete"] else None
        correct["pass_"] &= correct["source_emitted"] == manifest["count"]
    checkpoint_path = raw / "final-checkpoints.json"
    checkpoint = json.loads(checkpoint_path.read_text()) if checkpoint_path.exists() else {}
    checkpoints = {item["id"]: item for snap in samples for item in snap.get("checkpoints", {}).get("history", [])}
    checkpoints.update({item["id"]: item for item in checkpoint.get("history", [])})
    normal_checkpoints = [item for item in checkpoints.values() if item["status"] == "COMPLETED"
                          and phase["warm_until"] <= item["latest_ack_timestamp"] <= phase["measure_until"]]
    confirmed = [row for row in series if phase["warm_until"] - 250 <= row["requested_ms"]
                 <= phase["measure_until"] + 500]
    actual = int(driver["ack_measure"]) / duration if driver else None
    normal = [row for row in series if row["clock_fresh"] and 0 <= row["t_s"] <= duration]
    stats = {key: trend(normal, key, duration) for key in
             ("read_lag", "committed_lag", "ack_minus_applied", "closed_window_residual")}
    rates = {}
    for key in ("source", "applied", "output_rows", "visible_events", "ack", "sink_input",
                "tm_usage_usec", "tm_nr_throttled", "tm_throttled_usec", "jm_usage_usec", "kafka_usage_usec",
                "client_usage_usec", "collector_cpu_s", "producer_thread_ns", "observer_thread_ns"):
        role, _, stat = key.partition("_")
        if role in ("tm", "jm", "kafka", "client"):
            difference = counter_delta(cgroup_series(samples, role, phase["warm_until"]), stat, duration)
        else:
            difference = counter_delta(series, key, duration)
        rates[key] = difference / duration if difference is not None else None
    ratio = rates["applied"] / actual if rates["applied"] is not None and actual else None
    completed = len(normal_checkpoints)
    failed = checkpoint.get("counts", {}).get("failed")
    minimum_checkpoints = 6 if config["phase"] == "confirmation" else 2 if duration >= 90 else 1 if duration >= 30 else 0
    processor = mode != "producer"
    reasons = []
    invalid = []
    if not actual or not .95 <= actual / config["rate"] <= 1.05:
        invalid.append("actual input outside target ±5%")
    if processor:
        needed = ("read_lag", "ack_minus_applied") + (("closed_window_residual",) if mode == "aggregate" else ())
        intended_samples = duration // manifest["sample_interval_seconds"] + 1
        good = [row for row in confirmed if row["subtask_coverage"] and row["clock_fresh"] and
                all(row[key] is not None for key in needed) and row["tm_usage_usec"] is not None
                and row["windows_available_b"] is not None]
        gap = max((b["t_s"] - a["t_s"] for a, b in zip(good, good[1:])), default=duration)
        if (len(good) < math.ceil(intended_samples * .95) or gap > 15 or ratio is None
                or any(stats[key]["slope"] is None or stats[key]["growth"] is None for key in needed)):
            invalid.append(f"required metric coverage/edge counters ({len(good)}/{intended_samples}, gap={gap:.2f}s)")
        if ratio is not None and ratio < .99:
            reasons.append("processing/actual input < 0.99")
        for key in needed:
            slope, growth = stats[key]["slope"], stats[key]["growth"]
            if slope is not None and growth is not None and actual and (
                    slope > max(1, actual * .005) or growth > max(8, actual)):
                reasons.append(f"growing {key}")
        if completed < minimum_checkpoints or failed != 0:
            reasons.append(f"checkpoint threshold not met: completed={completed}, failed={failed}")
    if not correct["pass_"] or any(row["late"] for row in series):
        status = "INVALID_CORRECTNESS"
        reasons = ["post-drain accuracy or late records"] + invalid + reasons
    elif invalid:
        status, reasons = "INVALID", invalid + reasons
    else:
        status = "VALID_UNSTABLE" if reasons else "VALID_STABLE"

    ingest = [int(row["applied_ms"]) - int(row["send_ms"]) for path in raw.glob("applied-*.csv")
              for row in rows(path) if phase["warm_until"] <= int(row["send_ms"]) < phase["measure_until"]]
    time_shift = phase["start"] - phase["epoch"]
    visibility = [int(row["visible_ms"]) - int(row["end_ms"]) - time_shift for row in observed
                  if phase["warm_until"] <= int(row["end_ms"]) + time_shift < phase["measure_until"]]
    write_csv(derived / "series.csv", series)
    write_csv(derived / "subtasks.csv", subtasks)
    chart(derived / "run.svg", manifest["run_id"], config, series, duration)
    summary = dict(run_id=manifest["run_id"], config=config, status=status, reasons=reasons,
                   actual_input_eps=actual, rates_per_second=rates, applied_over_actual=ratio,
                   correctness=correct, trends=stats, checkpoints_completed_during_measure=completed,
                   checkpoints_failed=failed, checkpoint_history=sorted(checkpoints.values(), key=lambda x: x["id"]),
                   shuffle_during_measure=shuffle_summary(subtasks, duration),
                   latency_ms=dict(ingest_to_apply=distribution(ingest), window_to_visibility=distribution(visibility)),
                   source_yaml=manifest.get("compose_sha256"), analysis_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                   analysis_command=f"python3 scripts/analyze.py {directory}",
                   raw_sha256={path.name: hashlib.sha256(path.read_bytes()).hexdigest()
                               for path in raw.iterdir() if path.suffix in (".csv", ".json", ".jsonl")})
    (derived / "summary.json").write_text(json.dumps(summary, indent=2, allow_nan=False) + "\n")
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    manifest = json.loads((args.directory / "manifest.json").read_text())
    raw = args.directory / "raw"
    for name, expected in manifest["raw_sha256"].items():
        with (raw / name).open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != expected:
                parser.error(f"Raw hash mismatch: {name}")
    summary = analyze(args.directory, manifest)
    print(summary["run_id"], summary["status"])


if __name__ == "__main__":
    main()
