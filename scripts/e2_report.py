"""Regenerate E2 comparisons and charts from the campaign and sealed run evidence."""

from collections import defaultdict
from html import escape
from itertools import combinations
import json
import os
from statistics import median

from analyze import analyze, cgroup_series, counter_delta, total, write_csv
from e1 import SEEDS, STABLE, UNSTABLE, manifest_dir, published, read_json, report_reasons, vertex_max, vertex_stats
from e1_report import COLORS, VERTEX_LABELS, VERTICES, grid, save_svg, svg_start
from e2 import CAMPAIGN, CELLS, COMMON, E1_CELLS, HIGH, condition
from e2_controls import audit, load_samples, raw_checksums
from run import LOCK_ROOT

LATENCIES = ("ingest_to_apply", "window_to_visibility")
GC = "Status.JVM.GarbageCollector.All."
DISPLAY = dict(baseline="Baseline", targeted="Targeted P", cpu="CPU only", both="CPU + P", all="All P")


def results(path):
    if not path.exists():
        return []
    return [row for line in path.read_text().splitlines() if (row := json.loads(line))["event"] == "result"]


def reference_runs(allocation):
    journal = {record["run_id"]: record for record in results(LOCK_ROOT / "e1/confirmation.jsonl")}
    for cell, refs in allocation["e1_cells"].items():
        for ref in refs:
            yield (journal[ref["run_id"]] | condition(cell, E1_CELLS[cell], ref["seed"], ref["phase"])
                   | ref | {"source": "E1"})


def cpu_metrics(samples, start, duration):
    metrics = {}
    for role in ("tm", "jm", "kafka", "client"):
        counters = cgroup_series(samples, role, start)
        usage = counter_delta(counters, "usage_usec", duration)
        metrics[role + "_cores"] = None if usage is None else usage / 1e6 / duration
        if role == "tm":
            metrics["tm_cpu_seconds"] = None if usage is None else usage / 1e6
            metrics["tm_throttled_periods"] = counter_delta(counters, "nr_throttled", duration)
            throttle = counter_delta(counters, "throttled_usec", duration)
            metrics["tm_throttled_seconds"] = None if throttle is None else throttle / 1e6
    return metrics


def gc_metrics(samples, start, duration):
    counters = []
    for sample in samples:
        instant = sample.get("metric_snapshot_ms")
        if instant is None or not -950 <= instant - sample["wall_ms"] <= 2400:
            continue
        for endpoint, reading in sample.items():
            if endpoint.startswith("/taskmanagers/"):
                values = reading.get("values", {})
                counters.append(dict(t_s=(instant - start) / 1000, count=metric_int(values, GC + "Count"),
                                     time_ms=metric_int(values, GC + "Time")))
    return dict(gc_events=counter_delta(counters, "count", duration),
                gc_time_ms=counter_delta(counters, "time_ms", duration))


def metric_int(values, key):
    value = values.get(key)
    return int(value) if value is not None else None


def per_record_metrics(applied, quota, used):
    return dict(applied_per_allocated_core=applied / quota if applied is not None else None,
                applied_per_cpu_second=applied / used if applied is not None and used else None,
                allocated_cpu_seconds_per_million=1e6 * quota / applied if applied else None,
                tm_cpu_seconds_per_million=1e6 * used / applied if applied and used is not None else None)


def summarize(run, allocation):
    directory = manifest_dir(run)
    raw = directory / "raw"
    manifest = read_json(directory / "manifest.json")
    record = {"source": "E2", **run}
    record.update(reasons=report_reasons(run["reasons"]), raw_path=str(raw.relative_to(LOCK_ROOT.parent)),
                  raw_files=len(manifest["raw_sha256"]), published=published(run),
                  correct=None, actual=None, errors=[])
    if run["status"] not in (STABLE, UNSTABLE):
        if raw_checksums(raw) != manifest["raw_sha256"]:
            raise RuntimeError(f"Raw SHA-256 mismatch at {directory}")
        record["errors"] = ["failed runner or invalid measurement"]
        return record, None
    controls = audit(CAMPAIGN, run, allocation)
    record["errors"].extend(controls["errors"])
    duration = manifest["config"]["measure"]
    summary = analyze(directory, manifest)
    if (summary["status"], summary["reasons"]) != (run["status"], run["reasons"]):
        record["errors"].append("regenerated verdict differs from sealed result")
    correct = summary["correctness"]
    phases = manifest["phases_ms"]
    start = phases["warm_until"]
    samples = load_samples(raw)
    normal = [sample for sample in samples if start <= sample["wall_ms"] < phases["measure_until"]]
    rates = summary["rates_per_second"]
    applied = rates["applied"]
    cpu = cpu_metrics(samples, start, duration)
    gc = gc_metrics(samples, start, duration)
    vertices = vertex_stats(directory, duration)
    vm_cpu = [dict(t_s=(sample["end_wall_ms"] - start) / 1000,
                   used=sum(sample["vm"]["cpu_ticks"][i] for i in (0, 1, 2, 5, 6, 7))) for sample in samples]
    vm_usage = counter_delta(vm_cpu, "used", duration)
    shuffle = summary["shuffle_during_measure"]
    downstream = [shuffle.get(vertex, {}) for vertex in VERTICES[1:]]
    local_bytes = total([row.get("local_bytes") for row in downstream])
    remote_bytes = total([row.get("remote_bytes") for row in downstream])
    received = total([row.get("records_in") for row in downstream])
    record.update(actual=summary["actual_input_eps"], correct=correct["pass_"],
                  verified_events=correct.get("reflected"), verified_rows=correct.get("unique_rows"),
                  applied_over_actual=summary["applied_over_actual"],
                  checkpoints=summary["checkpoints_completed_during_measure"],
                  failed_checkpoints=summary["checkpoints_failed"],
                  effective_tm_quota=controls["effective"]["tm"]["cpu.max"],
                  total_slots=controls["total_slots"], occupied_slots=controls["occupied_slots"],
                  scheduler_cores=controls["scheduler_cores"], jvm_processors=controls["jvm_processors"],
                  vm_cores=None if vm_usage is None else vm_usage / os.sysconf("SC_CLK_TCK") / duration,
                  vm_available_min_b=min((s["vm"]["memory"]["MemAvailable"] for s in normal), default=None),
                  windows_available_min_b=min((s["windows"]["available"] for s in normal
                                              if "available" in s["windows"]), default=None),
                  kafka_disk_max_kib=max((int(s["kafka"]["kafka_disk_kib"]) for s in samples
                                          if "kafka_disk_kib" in s["kafka"]), default=None),
                  tm_peak_memory_b=max((int(s["tm"]["memory.current"].rstrip(";")) for s in normal
                                        if "memory.current" in s["tm"]), default=None),
                  tm_heap_peak_b=max((int(v["values"]["Status.JVM.Memory.Heap.Used"]) for s in normal
                                      for k, v in s.items() if k.startswith("/taskmanagers/")
                                      and "Status.JVM.Memory.Heap.Used" in v.get("values", {})), default=None),
                  shuffle_local_b=local_bytes, shuffle_remote_b=remote_bytes, shuffle_received=received,
                  shuffle_local_b_per_applied=local_bytes / (applied * duration) if applied and local_bytes is not None else None,
                  **cpu, **gc, **per_record_metrics(applied, run["cpu"], cpu["tm_cores"]))
    for name in ("source", "applied", "visible_events", "output_rows", "sink_input"):
        record[name + "_per_s"] = rates[name]
    for metric, stat in summary["trends"].items():
        record[metric + "_slope"] = stat["slope"]
        record[metric + "_growth"] = stat["growth"]
    for name in LATENCIES:
        for percentile, value in summary["latency_ms"][name].items():
            record[name + "_" + percentile] = value
    for name, vlabel in zip(VERTICES, VERTEX_LABELS):
        for key in ("busy", "bp"):
            record[f"{vlabel}_{key}"] = vertex_max(vertices, name, key + "_ms_s")
    for phase_key in ("start", "warm_until", "measure_until", "tail_until"):
        record[phase_key + "_ms"] = phases[phase_key]
    if not correct["pass_"] or any(record[key] is None for key in
            ("actual", "applied_per_cpu_second", "ingest_to_apply_p99", "window_to_visibility_p99",
             "keyed_busy", "keyed_bp", "read_lag_slope", "closed_window_residual_slope")):
        record["errors"].append("missing required E2 evidence or failed correctness")
    detail = dict(controls=controls, subtasks=vertices, shuffle=shuffle,
                  checkpoint_history=summary["checkpoint_history"])
    (directory / "derived/e2-result.json").write_text(json.dumps(dict(record=record, **detail), indent=2) + "\n")
    return record, detail


def valid(run):
    return run["status"] in (STABLE, UNSTABLE) and not run["errors"] and run["correct"] and run["actual"] is not None


def repeated(trials, status):
    return (sorted(run["seed"] for run in trials) == list(SEEDS)
            and all(valid(run) and run["status"] == status for run in trials))


def input_delta(a, b):
    return abs(a - b) / min(a, b)


def capacity(records):
    table = []
    for cell in CELLS:
        by_rate = defaultdict(list)
        for run in records:
            if run["cell"] == cell and run["phase"] == "confirmation" and run["published"]:
                by_rate[run["rate"]].append(run)
        stable = max((rate for rate, trials in by_rate.items() if repeated(trials, STABLE)), default=None)
        higher = min((rate for rate in by_rate if stable is not None and rate > stable), default=None)
        upper = higher if higher is not None and repeated(by_rate[higher], UNSTABLE) else None
        inversion = stable is not None and any(rate < stable and repeated(trials, UNSTABLE)
                                               for rate, trials in by_rate.items())
        stable_trials = by_rate.get(stable, [])
        inputs = [run["actual"] for run in stable_trials]
        upper_inputs = [run["actual"] for run in by_rate.get(upper, [])]
        bound = "mixed" if inversion else "bracket" if upper else "lower" if stable else "N/A"
        quota = CELLS[cell][0]
        table.append(dict(cell=cell, quota=quota, bound=bound, stable_target=stable, next_target=higher,
                          actual_median=median(inputs) if inputs else None,
                          actual_min=min(inputs, default=None), actual_max=max(inputs, default=None),
                          upper_actual_min=min(upper_inputs, default=None), upper_actual_max=max(upper_inputs, default=None),
                          stable_ids=[r["run_id"] for r in stable_trials],
                          upper_ids=[r["run_id"] for r in by_rate.get(upper, [])],
                          next_trials=[dict(run_id=r["run_id"], status=r["status"], valid=valid(r))
                                       for r in by_rate.get(higher, [])],
                          stable_actual_per_allocated_core=median(inputs) / quota if inputs else None,
                          bounded_capacity_estimate=median(inputs) if bound == "bracket" else None,
                          capacity_per_allocated_core=median(inputs) / quota if bound == "bracket" else None,
                          cpu_gain_per_relative_quota_increase=None))
    by_cell = {point["cell"]: point for point in table}
    for before, after in (("baseline", "cpu"), ("targeted", "both")):
        base, scaled = by_cell[before], by_cell[after]
        if base["bound"] == scaled["bound"] == "bracket":
            scaled["cpu_gain_per_relative_quota_increase"] = (
                (scaled["actual_median"] / base["actual_median"] - 1) / (scaled["quota"] / base["quota"] - 1))
    return table


PAIRS = tuple(combinations(CELLS, 2))
PAIR_METRICS = ("applied_per_s", "tm_cpu_seconds_per_million", "allocated_cpu_seconds_per_million",
                "ingest_to_apply_p99", "window_to_visibility_p99", "keyed_busy", "keyed_bp", "tm_cores",
                "shuffle_local_b_per_applied")


def paired(records):
    table = []
    for rate in (COMMON, HIGH):
        for left, right in PAIRS:
            trials = {cell: [r for r in records if r["phase"] == "confirmation"
                             and r["rate"] == rate and r["cell"] == cell and r["published"]] for cell in (left, right)}
            if not all(trials.values()):
                continue
            for seed in SEEDS:
                a, b = ([r for r in trials[cell] if r["seed"] == seed] for cell in (left, right))
                if len(a) != 1 or len(b) != 1:
                    continue
                a, b = a[0], b[0]
                discrepancy = input_delta(a["actual"], b["actual"]) if valid(a) and valid(b) else None
                comparable = discrepancy is not None and discrepancy <= .02 and a["status"] == b["status"] == STABLE
                values = {}
                if comparable:
                    for key in PAIR_METRICS:
                        if a[key] is not None and b[key] is not None:
                            values[key + "_delta"] = b[key] - a[key]
                            values[key + "_relative"] = b[key] / a[key] - 1 if a[key] else None
                table.append(dict(target=rate, seed=seed, left=left, right=right, left_id=a["run_id"],
                                  right_id=b["run_id"], left_status=a["status"], right_status=b["status"],
                                  actual_relative_delta=discrepancy, stable_matched=comparable, **values))
    return table


CELL_METRICS = ("actual", "applied_per_s", "tm_cores", "tm_cpu_seconds", "tm_throttled_seconds",
                "tm_throttled_periods", "tm_peak_memory_b", "tm_heap_peak_b", "gc_events", "gc_time_ms",
                "shuffle_local_b_per_applied", "shuffle_local_b", "shuffle_remote_b", "shuffle_received",
                "applied_per_allocated_core", "applied_per_cpu_second", "tm_cpu_seconds_per_million",
                "allocated_cpu_seconds_per_million", "ingest_to_apply_p50", "ingest_to_apply_p95",
                "ingest_to_apply_p99", "window_to_visibility_p50", "window_to_visibility_p95",
                "window_to_visibility_p99", "read_lag_slope", "ack_minus_applied_slope",
                "closed_window_residual_slope") + tuple(f"{v}_{m}" for v in VERTEX_LABELS for m in ("busy", "bp"))


def cells_at(records, rate):
    table = []
    for cell in CELLS:
        trials = [r for r in records if r["phase"] == "confirmation" and r["rate"] == rate and r["cell"] == cell]
        if not trials:
            continue
        good = [r for r in trials if valid(r)]
        publications = [r for r in trials if r["published"]]
        point = dict(cell=cell, target=rate, quota=CELLS[cell][0], seed_n=len({r["seed"] for r in good}),
                     stable=sum(r["status"] == STABLE for r in good), stable_repeated=repeated(publications, STABLE),
                     valid=len(good), attempts=len(trials), publications=len(publications),
                     run_ids=[r["run_id"] for r in trials])
        for key in CELL_METRICS:
            values = [r[key] for r in good if r[key] is not None]
            point[key] = median(values) if values else None
            point[key + "_min"] = min(values, default=None)
            point[key + "_max"] = max(values, default=None)
        table.append(point)
    return table


def matched_configurations(cells, pair_table, target):
    baseline = next((cell for cell in cells if cell["cell"] == "baseline" and cell["stable_repeated"]), None)
    if baseline is None:
        return dict(quota=None, cells=[], eligible=[])
    qualifying = ["baseline"]
    for cell in cells:
        pairs = [p for p in pair_table if (p["target"], p["left"], p["right"]) == (target, "baseline", cell["cell"])]
        if cell["stable_repeated"] and sorted(p["seed"] for p in pairs if p["stable_matched"]) == list(SEEDS):
            qualifying.append(cell["cell"])
    quota = min(CELLS[cell][0] for cell in qualifying)
    return dict(quota=quota, cells=[cell for cell in qualifying if CELLS[cell][0] == quota], eligible=qualifying)


def write_table(path, records):
    columns = list(dict.fromkeys(key for record in records for key in record))
    if not columns:
        path.write_text("")
        return
    def row(record):
        values = {key: record.get(key) for key in columns}
        return {key: json.dumps(value) if isinstance(value, (dict, list)) else value for key, value in values.items()}

    write_csv(path, [row(record) for record in records])


def fmt(value, precision=2):
    return "N/A" if value is None else f"{value:,.{precision}f}"


def comparison_svg(path, cells, panels, title, subtitle):
    width, plot_height = 1040, 192
    svg = svg_start(width, 86 + plot_height * len(panels), title, subtitle)
    for index, (key, label, ceiling) in enumerate(panels):
        top = 105 + index * plot_height
        bottom = top + 113
        values = [point[key + "_max"] for point in cells if point[key + "_max"] is not None]
        highest = ceiling if ceiling is not None else max(1, max(values, default=0) * 1.18)
        svg.append(f'<text x="94" y="{top-13}">{escape(label)}</text>')
        grid(svg, top, bottom, 0, highest)
        for column, point in enumerate(cells):
            x = 180 + column * 181
            value, low, high = (point[field] for field in (key, key + "_min", key + "_max"))
            if value is not None:
                value_y = bottom - value * (bottom - top) / highest
                low_y, high_y = (bottom - n * (bottom - top) / highest for n in (low, high))
                svg.append(f'<rect x="{x-13}" y="{value_y:.2f}" width="26" height="{bottom-value_y:.2f}" '
                           f'fill="{COLORS[list(CELLS).index(point["cell"])]}" opacity=".78"/>')
                svg.append(f'<path d="M{x},{low_y:.2f}V{high_y:.2f}m-7,0h14M{x-7},{low_y:.2f}h14" stroke="#20334b"/>')
            svg.append(f'<text x="{x}" y="{bottom+18}" text-anchor="middle">'
                       f'{escape(DISPLAY[point["cell"]])} · n={point["valid"]}</text>')
            svg.append(f'<text x="{x}" y="{bottom+35}" text-anchor="middle">{fmt(value)}</text>')
    save_svg(path, svg)


def capacity_svg(path, records, capacities):
    svg = svg_start(1040, 460, "E2 · Repeated stability and observed capacity bounds",
                    "Flink 1.20.5 · WSL2 / Ryzen 5600X · 300 s · confirmed trials in run-index.csv")
    top, bottom = 112, 365
    grid(svg, top, bottom, 0, 5000)
    svg.append('<text x="94" y="89">Actual Kafka ACK (events/s)</text>')
    for column, point in enumerate(capacities):
        x = 180 + column * 181
        for run in records:
            if run["cell"] == point["cell"] and run["phase"] == "confirmation" and run["actual"] is not None:
                y = bottom - run["actual"] * (bottom - top) / 5000
                color = {"VALID_STABLE": "#137b63", "VALID_UNSTABLE": "#a34a35"}[run["status"]] if valid(run) else "#6d7680"
                svg.append(f'<circle cx="{x+14*(run["seed"]-42)}" cy="{y:.2f}" r="4" fill="{color}"/>')
        actual = point["actual_median"]
        if actual is not None:
            y = bottom - actual * (bottom - top) / 5000
            svg.append(f'<path d="M{x-30},{y:.2f}h60" stroke="#283552" stroke-width="2"/>')
        bound = "≥" if point["bound"] == "lower" else ""
        svg.append(f'<text x="{x}" y="390" text-anchor="middle">{DISPLAY[point["cell"]]}</text>')
        svg.append(f'<text x="{x}" y="411" text-anchor="middle">{bound}{fmt(actual)}</text>')
    svg.append('<text x="94" y="445">Green stable · rust unstable · gray invalid · line highest 3/3 stable actual median</text>')
    save_svg(path, svg)


def render_report(path, evidence, records):
    lines = [f'# E2 · CPU와 Operator Parallelism · {evidence["gate"]}', '',
             '[사전 프로토콜](../../../docs/CPU-PARALLELISM-PROTOCOL.md) · [배정](../plan.json) · '
             '[실행 일지](../exploration.jsonl) · [장기 일지](../confirmation.jsonl) · [run별 수치](run-index.csv) · '
             '[paired 비교](pairs.csv) · [조건별 수치](cells.csv) · [capacity 표](capacity.csv) · [검증 근거](evidence.json)', '',
             '환경은 Flink 1.20.5, Ryzen 5 5600X/WSL2, Docker Desktop 29.4.0이다. TM 1개와 8 slots에서 '
             'quota 상당량과 Source/Parse/Keyed/Writer/Committer P를 비교했다. 장기 정상구간은 300초다.', '',
             '## 동일 actual 부하의 처리량과 비용', '',
             '[CPU·효율](efficiency.svg) · [vertex Busy/BP](operators.svg) · [지연](latency.svg)', '',
             '| 목표 / 조건 | TM quota | Source / Keyed / Sink P | 안정 / 발행 / 시도 | ACK/s | rawApplied/s | TM 사용 코어 | 처리량/할당 코어 | 처리량/CPU-second | CPU-s/백만 applied | 처리 p99 (ms) | 가시성 p99 (ms) |',
             '|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|']
    keys = ("actual", "applied_per_s", "tm_cores", "applied_per_allocated_core", "applied_per_cpu_second",
            "tm_cpu_seconds_per_million", "ingest_to_apply_p99", "window_to_visibility_p99")
    for point in evidence["cells"]:
        quota, source, keyed, sink = CELLS[point["cell"]]
        lines.append(f'| {point["target"]:,} / {point["cell"]} | {quota} | {source} / {keyed} / {sink} | '
                     f'{point["stable"]}/{point["publications"]}/{point["attempts"]} | '
                     + " | ".join(fmt(point[key], 3 if key == "tm_cores" else 2) for key in keys) + " |")
    lines.extend(["", "각 수치는 유효 run의 중앙값이다. 지연 p99는 run마다 먼저 계산하고 셀에서 중앙값을 구했다. "
                  "CPU-seconds는 cgroup usage 차분에서 계산한다. 할당 코어 기준은 quota를 분모로 쓴다. "
                  "절대 latency SLO 없이 공통 안정 기준과 지연 분포를 대조했다.", ""])
    for target, data in evidence["matched"].items():
        if data["eligible"]:
            lines.append(f'- {int(target):,} events/s의 baseline과 seed별 actual이 2% 이내로 일치하는 안정 조합은 '
                         f'{", ".join(data["eligible"])}다. 최소 검증 quota '
                         f'{fmt(data["quota"], 0)}코어 상당은 {", ".join(data["cells"])}에서 확인했다.')
        if data["max_actual_pair_delta"] is not None:
            lines.append(f'- {int(target):,} events/s에서 검증한 seed별 실제 입력률의 최대 상대 차이는 '
                         f'{data["max_actual_pair_delta"]:.4%}였다.')
    lines.extend(["", "## Capacity 경계", "", "[Capacity 도표](capacity.svg)", "",
                  "| 조건 | 검증된 안정 actual 범위 (events/s) | 불안정 상단 (events/s) | 안정 하한/할당 코어 | 최대 capacity/할당 코어 | CPU 증설 대비 capacity 개선율 |",
                  "|---|---:|---:|---:|---:|---:|"])
    for cap in evidence["capacity"]:
        actual = fmt(cap["actual_median"])
        lower = f'{actual} [{fmt(cap["actual_min"])}–{fmt(cap["actual_max"])}]' if cap["actual_median"] is not None else actual
        if cap["bound"] == "lower":
            lower = "≥" + lower
        upper = f'{fmt(cap["upper_actual_min"])}–{fmt(cap["upper_actual_max"])}' if cap["upper_actual_min"] is not None else "N/A"
        gain = cap["cpu_gain_per_relative_quota_increase"]
        lines.append(f'| {cap["cell"]} | {lower} | {upper} | {fmt(cap["stable_actual_per_allocated_core"])} | '
                     f'{fmt(cap["capacity_per_allocated_core"])} | {fmt(gain)} |')
    lines.extend(["", "장기 불안정 상단이 확보되지 않은 조건의 최대치와 capacity 효과는 N/A다. "
                  "시험 상한 4,700 events/s는 pilot에서 확인한 입출력 여유를 기준으로 정했다. 안정 하한은 조건별 탐색 범위에 따라 달라진다.",
                  "", "## 병목 전후와 전체 P 비용", "", "[4,700 events/s의 keyed Busy/BP](operators-high.svg)", ""])
    for comparison in evidence["contrasts"]:
        lines.append(comparison)
    lines.extend(["", "## 구성 및 원본", "",
                  "Source·Parse·Keyed·Writer·Committer는 별도 vertex이고 maxP=128이다. "
                  "parse→keyed는 HASH다. targeted/both의 keyed→Writer는 REBALANCE이며 같은 P의 edge는 FORWARD다. "
                  "실제 shuffle은 수신 vertex에서 local/remote bytes와 records를 세었다. "
                  "slot 점유는 최대 operator P와 일치하고 TM cgroup과 scheduler CPU 표현을 따로 기록했다.", "",
                  "| 출처 | 조건 | 목표 | seed | 상태 | 검증·제외 | 원본 · 시계열 |",
                  "|---|---|---:|---:|---|---|---|"])
    for r in records:
        relative = f"../../{r['phase']}/{r['run_id']}"
        chart = f' · [시계열]({relative}/derived/run.svg)' if valid(r) else ""
        validation = "통과" if valid(r) else ", ".join(r["errors"] + r["reasons"]).replace("|", "\\|")
        lines.append(f'| {r["source"]}/{r["phase"]} | {r["cell"]} | {r["rate"]:,} | {r["seed"]} | {r["status"]} | '
                     f'{validation} | [{r["run_id"]}]({relative}/manifest.json){chart} |')
    path.write_text("\n".join(lines) + "\n")


def contrasts(pairs, common, high):
    output = []
    for target in (COMMON, HIGH):
        table = {row["cell"]: row for row in (common if target == COMMON else high)}
        for left, right in (("baseline", "targeted"), ("baseline", "cpu"), ("targeted", "both"), ("targeted", "all")):
            matched = [p for p in pairs if (p["target"], p["left"], p["right"], p["stable_matched"])
                       == (target, left, right, True)]
            if len(matched) != len(SEEDS):
                continue
            a, b = table[left], table[right]
            costs = [r["tm_cpu_seconds_per_million_relative"] * 100 for r in matched]
            output.append(f'- {target:,} events/s, {left} → {right}. 최대 subtask 평균 keyed Busy는 '
                          f'{fmt(a["keyed_busy"], 1)} → {fmt(b["keyed_busy"], 1)} ms/s였다. '
                          f'실사용 CPU-s/백만 applied의 seed별 변화율 중앙값은 {median(costs):+.2f}%였다. '
                          f'범위는 {min(costs):+.2f}~{max(costs):+.2f}%였다. '
                          f'parse/keyed/Writer BP 중앙값은 '
                          f'{"/".join(fmt(a[k + "_bp"], 1) for k in ("parse", "keyed", "writer"))} → '
                          f'{"/".join(fmt(b[k + "_bp"], 1) for k in ("parse", "keyed", "writer"))} ms/s였다. '
                          f'수신 shuffle local B/applied는 {fmt(a["shuffle_local_b_per_applied"])} → '
                          f'{fmt(b["shuffle_local_b_per_applied"])}였다. [paired run ID와 수치](pairs.csv)')
    return output


def main():
    allocation = read_json(CAMPAIGN / "plan.json")
    reports = CAMPAIGN / "derived"
    reports.mkdir(exist_ok=True)
    trials = [r for phase in allocation["order"] for r in results(CAMPAIGN / f"{phase}.jsonl")]
    records = []
    details = {}
    for run in [*trials, *reference_runs(allocation)]:
        record, detail = summarize(run, allocation)
        records.append(record)
        if detail:
            details[run["run_id"]] = detail
    common, high = (cells_at(records, target) for target in (COMMON, HIGH))
    caps = capacity(records)
    paired_rows = paired(records)
    matched = {}
    for target, cells in ((COMMON, common), (HIGH, high)):
        matched[target] = dict(matched_configurations(cells, paired_rows, target),
                               max_actual_pair_delta=max((p["actual_relative_delta"] for p in paired_rows
                                                          if p["target"] == target and p["actual_relative_delta"]
                                                          is not None), default=None))
    measured = [r for r in records if r["source"] == "E2" and valid(r)]
    expected = {(r["phase"], r["cell"], r["rate"], r["seed"]) for batch in allocation["order"].values() for r in batch}
    observed = {(r["phase"], r["cell"], r["rate"], r["seed"]) for r in measured}
    comparable = all(sum(p["stable_matched"] for p in paired_rows
                         if (p["target"], p["left"], p["right"]) == (COMMON, a, b)) == len(SEEDS)
                     for a, b in PAIRS)
    high_comparable = all(sum(p["actual_relative_delta"] is not None and p["actual_relative_delta"] <= .02
                              for p in paired_rows if (p["target"], p["left"], p["right"]) == (HIGH, a, b))
                          == len(SEEDS) for a, b in combinations(("baseline", "targeted", "cpu"), 2))
    references_ok = all(repeated([r for r in records if r["source"] == "E1" and r["cell"] == cell], STABLE)
                        for cell in E1_CELLS)
    gate = ("PASS" if len(measured) == len(expected) and observed == expected and comparable and high_comparable
            and references_ok and all(cap["stable_target"] is not None for cap in caps)
            else "PARTIAL" if measured else "BLOCKED")
    evidence = dict(gate=gate, cells=common + high, capacity=caps, matched=matched, raw_files=sum(r["raw_files"] for r in records),
                    attempt_count=len(trials), valid_e2=len(measured), expected_e2=len(expected),
                    valid_references=references_ok, common_matched=comparable, high_matched=high_comparable,
                    contrasts=contrasts(paired_rows, common, high), run_details=details)
    write_table(reports / "run-index.csv", records)
    write_table(reports / "pairs.csv", paired_rows)
    write_table(reports / "cells.csv", common + high)
    write_table(reports / "capacity.csv", caps)
    (reports / "evidence.json").write_text(json.dumps(evidence, indent=2, allow_nan=False) + "\n")
    comparison_svg(reports / "efficiency.svg", common,
                   (("applied_per_s", "Original events applied per second", None),
                    ("tm_cores", "TM CPU-seconds consumed per second", None),
                    ("allocated_cpu_seconds_per_million", "Allocated TM CPU-seconds per million applied", None),
                    ("tm_cpu_seconds_per_million", "Consumed TM CPU-seconds per million applied", None)),
                   "E2 · CPU and throughput at the same input", "3,700 events/s target · Flink 1.20.5 / WSL2 · 300 s · median and min–max")
    comparison_svg(reports / "operators.svg", common,
                   tuple((f"{v}_{m}", f"{v.capitalize()}: max subtask mean {m.upper()} (ms/s)", 1000)
                         for v in VERTEX_LABELS for m in ("busy", "bp")),
                   "E2 · Busy and backpressure across the pipeline", "3,700 events/s target · Flink 1.20.5 / WSL2 · 300 s · median and min–max")
    comparison_svg(reports / "operators-high.svg", high,
                   (("keyed_busy", "Keyed: max subtask mean Busy (ms/s)", 1000),
                    ("parse_bp", "Parse: max subtask mean BP (ms/s)", 1000),
                    ("keyed_bp", "Keyed: max subtask mean BP (ms/s)", 1000),
                    ("writer_bp", "Writer: max subtask mean BP (ms/s)", 1000)),
                   "E2 · Keyed workload at the upper tested rate",
                   "4,700 events/s target · Flink 1.20.5 / WSL2 · 300 s · median and min–max")
    comparison_svg(reports / "latency.svg", common,
                   (("ingest_to_apply_p99", "Ingest to apply p99 (ms)", None),
                    ("window_to_visibility_p99", "Window end to visibility p99 (ms)", None)),
                   "E2 · Latency at the same input", "3,700 events/s target · Flink 1.20.5 / WSL2 · 300 s · run p99 median and min–max")
    capacity_svg(reports / "capacity.svg", records, caps)
    render_report(reports / "report.md", evidence, records)
    print(f"E2 {gate}, {len(measured)}/{len(expected)} valid E2 runs and {evidence['raw_files']} sealed raw files. {reports}")


if __name__ == "__main__":
    main()
