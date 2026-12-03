"""Rebuild E1 tables, run charts and the report from the campaign journal and sealed raw data."""

from html import escape
import json
import os
from pathlib import Path
from statistics import median

from analyze import analyze, number, rows, write_csv
from e1 import (PARALLELISMS, SEEDS, STABLE, STAGES, UNSTABLE, keyed_near_limit, keyed_pattern,
                manifest_dir, read_json, report_reasons, vertex_max, vertex_stats)
from run import LOCK_ROOT, ROOT, sha

VERTICES = ("Source: kafka-source", "parse", "keyed-window", "kafka-sink: Writer", "kafka-sink: Committer")
VERTEX_LABELS = ("source", "parse", "keyed", "writer", "committer")
COLORS = ("#087c83", "#bc5525", "#6752b6", "#aa365a", "#465b71")
CONTROLLED = {"cpu": 2, "mode": "aggregate", "experiment": "E1", "payload": 128,
              "hot": 0, "keys": 1024, "rounds": 65536, "latency_sample": 1024}
LIMITS = {"tm": (200000, 3072), "jm": (50000, 1280), "kafka": (125000, 1536), "client": (100000, 768)}


def validate_controls(directory, manifest, run, plan, samples):
    config = manifest["config"]
    phase = manifest.get("phases_ms", {})
    _, _, warm, measure, tail = STAGES[run["phase"]]
    expected = dict(CONTROLLED, phase=run["phase"], rate=run["rate"], seed=run["seed"],
                    source_p=run["p"], keyed_p=run["p"], sink_p=run["p"],
                    warm=warm, measure=measure, tail=tail)
    errors = [f"config {key}" for key, value in expected.items() if value != config[key]]
    if manifest.get("jar_sha256") != plan["jar_sha256"]:
        errors.append("JAR hash")
    for field in ("runner", "analysis"):
        filename = "run" if field == "runner" else "analyze"
        if manifest.get("source_sha256", {}).get(f"scripts/{filename}.py") != plan[f"{field}_sha256"]:
            errors.append(f"{field} hash")
    if manifest["cleanup"] or (run["exit_code"] != 0 and run["status"] in (STABLE, UNSTABLE)):
        errors.append("runner exit or cleanup")
    if not (directory / "start").exists():
        return errors + ["publication did not start"]
    if not phase or [phase[b] - phase[a] for a, b in zip(
            ("start", "warm_until", "measure_until"), ("warm_until", "measure_until", "tail_until"))
            ] != [1000 * seconds for seconds in (warm, measure, tail)]:
        errors.append("phase boundaries")

    raw = directory / "raw"
    if not (raw / "startup-resources.json").exists():
        return errors + ["missing startup resource limits"]
    startup = read_json(raw / "startup-resources.json")
    for role, (quota, memory) in LIMITS.items():
        effective = {field: {group[role][field].rstrip(";") for group in [startup, *samples]
                             if field in group.get(role, {})}
                     for field in ("cpu.max", "memory.max", "cpuset.cpus.effective")}
        if list(effective.values()) != [{f"{quota} 100000"}, {str(memory * 1024 ** 2)}, {"0-11"}]:
            errors.append(f"{role} effective limits")

    job = read_json(raw / "job.json")
    p = run["p"]
    vertex_ids = {vertex["id"]: vertex["name"] for vertex in job["vertices"]}
    edges = {(vertex_ids[parent["id"]], vertex_ids[node["id"]], parent["ship_strategy"], parent["exchange"])
             for node in job["plan"]["nodes"] for parent in node.get("inputs", [])}
    if ([(v["name"], v["parallelism"], v["maxParallelism"]) for v in job["vertices"]]
            != [(name, p, 128) for name in VERTICES]
            or edges != {(left, right, "HASH" if right == "keyed-window" else "FORWARD", "pipelined_bounded")
                         for left, right in zip(VERTICES, VERTICES[1:])}):
        errors.append("graph vertices, P, maxParallelism or edge")
    placement = read_json(raw / "placement.json")
    tms = read_json(raw / "taskmanagers.json")
    if (len(tms) != 1 or tms[0]["slotsNumber"] != 8 or tms[0]["freeSlots"] != 8 - p
            or any(len(v["subtasks"]) != p for v in placement)
            or any(task["taskmanager-id"] != tms[0]["id"] or task["attempt"] != 0
                   for v in placement for task in v["subtasks"])):
        errors.append("initial TM/slot placement or attempt")
    chk = read_json(raw / "checkpoint-config.json")
    if (chk["interval"], chk["timeout"], chk["state_backend"], chk["mode"], chk["max_concurrent"],
            chk["unaligned_checkpoints"]) != (30000, 60000, "HashMapStateBackend", "exactly_once", 1, False):
        errors.append("checkpoint config")
    if (raw / "final-job.json").exists() and read_json(raw / "final-job.json")["state"] != "FINISHED":
        errors.append("final job state")
    if (raw / "final-exceptions.json").exists() and read_json(raw / "final-exceptions.json")["all-exceptions"]:
        errors.append("Flink exceptions")
    if (raw / "initial-offsets.txt").read_text().splitlines() != [
            f"{name} latest=[0, 0, 0, 0, 0, 0, 0, 0]" for name in ("-in", "-out")]:
        errors.append("initial input/output offsets")
    return errors


def summarize(run, plan):
    directory = manifest_dir(run)
    manifest = read_json(directory / "manifest.json")
    raw = directory / "raw"
    if {path.name: sha(path) for path in raw.iterdir() if path.is_file()} != manifest["raw_sha256"]:
        raise RuntimeError(f"Raw files differ from the sealed manifest at {directory}")
    sample_file = raw / "samples.jsonl"
    samples = [json.loads(line) for line in sample_file.read_text().splitlines()] if sample_file.exists() else []
    errors = validate_controls(directory, manifest, run, plan, samples)
    derived = directory / "derived"
    derived.mkdir(exist_ok=True)
    summary = {}
    vertices = {}
    if (raw / "driver-final.csv").exists() and (raw / "final-job.json").exists() and samples:
        summary = analyze(directory, manifest)
        if summary["status"] != run["status"]:
            errors.append(f"regenerated verdict {summary['status']} differs from journal")
        vertices = vertex_stats(directory, manifest["config"]["measure"])
        run_chart(directory, summary, manifest["config"]["measure"])
    if (manifest["run_id"], manifest["benchmark_state"]) != (run["run_id"], run["status"]):
        errors.append("journal and manifest disagree")
    rates = summary.get("rates_per_second", {})
    trended = summary.get("trends", {})
    phase = manifest.get("phases_ms", {})
    normal = [sample for sample in samples if phase["warm_until"] <= sample["wall_ms"] < phase["measure_until"]]
    host_cpu = None
    if len(normal) >= 2:
        first, last = normal[0], normal[-1]
        busy_ticks = sum(last["vm"]["cpu_ticks"][i] - first["vm"]["cpu_ticks"][i] for i in (0, 1, 2, 5, 6, 7))
        host_cpu = busy_ticks / os.sysconf("SC_CLK_TCK") / ((last["mono_ns"] - first["mono_ns"]) / 1e9)
    record = dict(run, reasons=report_reasons(run["reasons"]), control_errors=errors,
                  actual=summary.get("actual_input_eps"),
                  correct=summary.get("correctness", {}).get("pass_"),
                  warm_started=bool(phase and (directory / "start").exists()),
                  tm_cores=cores(rates.get("tm_usage_usec")), kafka_cores=cores(rates.get("kafka_usage_usec")),
                  client_cores=cores(rates.get("client_usage_usec")), throttle_s=rates.get("tm_nr_throttled"),
                  jm_cores=cores(rates.get("jm_usage_usec")), vm_cores=host_cpu,
                  vm_available_min_b=min((sample["vm"]["memory"]["MemAvailable"] for sample in normal), default=None),
                  win_available_min_b=min((sample["windows"]["available"] for sample in normal
                                           if "available" in sample["windows"]), default=None),
                  kafka_disk_max_kib=max((int(sample["kafka"]["kafka_disk_kib"]) for sample in samples
                                          if "kafka_disk_kib" in sample["kafka"]), default=None),
                  checkpoints=summary.get("checkpoints_completed_during_measure"),
                  failed_checkpoints=summary.get("checkpoints_failed"),
                  ingest_p99_ms=summary.get("latency_ms", {}).get("ingest_to_apply", {}).get("p99"),
                  visibility_p99_ms=summary.get("latency_ms", {}).get("window_to_visibility", {}).get("p99"),
                  raw_hash_count=len(manifest["raw_sha256"]), keyed_pattern=keyed_pattern(vertices),
                  keyed_near_limit=keyed_near_limit(vertices),
                  **{key + "_per_s": rates.get(key) for key in
                     ("source", "applied", "visible_events", "output_rows", "sink_input")},
                  **{key + "_slope": trended.get(key, {}).get("slope") for key in
                     ("read_lag", "ack_minus_applied", "closed_window_residual")},
                  **{label + "_" + field: vertex_max(vertices, vertex, field + "_ms_s")
                     for label, vertex in zip(VERTEX_LABELS, VERTICES) for field in ("busy", "bp")})
    (derived / "e1-result.json").write_text(json.dumps(dict(record, vertices=vertices), indent=2) + "\n")
    return record


def cores(value):
    return None if value is None else value / 1_000_000


def points(campaign, phase):
    path = campaign / f"{phase}.jsonl"
    return [run for line in path.read_text().splitlines()
            if (run := json.loads(line))["event"] == "result"] if path.exists() else []


def capacity(records):
    result = []
    for p in PARALLELISMS:
        cells = {}
        for run in records:
            if run["p"] == p and run["phase"] == "confirmation" and run["warm_started"]:
                cells.setdefault(run["rate"], []).append(run)

        def all_status(trials, status):
            return (sorted(run["seed"] for run in trials) == list(SEEDS)
                    and all(run["status"] == status and not run["control_errors"] and run["correct"]
                            and run["actual"] is not None for run in trials))

        stable = max((rate for rate, trials in cells.items() if all_status(trials, STABLE)), default=None)
        higher = min((rate for rate in cells if stable and rate > stable), default=None)
        upper = higher if higher and all_status(cells[higher], UNSTABLE) else None
        # A lower overload contradicts a monotonic capacity bracket; preserve both sets of runs.
        inconsistent = any(stable and rate < stable and all_status(trials, UNSTABLE)
                           for rate, trials in cells.items())
        lower_values = [run["actual"] for run in cells.get(stable, [])]
        upper_values = [run["actual"] for run in cells.get(upper, [])]
        explored = [run for run in records if run["p"] == p and run["phase"] == "exploration"
                    and not run["control_errors"] and run["status"] == UNSTABLE
                    and (stable is None or run["rate"] > stable)]
        result.append(dict(p=p, stable_target=stable, actual_median=median(lower_values) if lower_values else None,
                           actual_min=min(lower_values, default=None), actual_max=max(lower_values, default=None),
                           stable_ids=[run["run_id"] for run in cells.get(stable, [])],
                           upper_target=upper, upper_actual_min=min(upper_values, default=None),
                           upper_actual_max=max(upper_values, default=None),
                           upper_ids=[run["run_id"] for run in cells.get(higher, [])],
                           next_long_target=higher, short_unstable_target=min((run["rate"] for run in explored), default=None),
                           short_unstable_ids=[run["run_id"] for run in explored],
                           bound="mixed" if inconsistent else "bracket" if upper else "lower" if stable else "N/A"))
    baseline = result[0]
    for point in result:
        comparable = point["bound"] == baseline["bound"] == "bracket"
        point["speedup"] = point["actual_median"] / baseline["actual_median"] if comparable else None
        point["parallel_efficiency"] = point["speedup"] / point["p"] if comparable else None
        previous = next((other for other in result if other["p"] * 2 == point["p"]), None)
        point["incremental_gain"] = (point["actual_median"] / previous["actual_median"] - 1
                                     if previous and previous["bound"] == point["bound"] == "bracket" else None)
    return result


def svg_start(width, height, title, subtitle):
    return [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img">',
            f'<title>{escape(title)}</title><desc>{escape(subtitle)}</desc>',
            '<rect width="100%" height="100%" fill="#fff"/>',
            '<g fill="#20334b" font-family="sans-serif" font-size="13">',
            f'<text x="48" y="30" font-size="20" font-weight="bold">{escape(title)}</text>',
            f'<text x="48" y="53">{escape(subtitle)}</text>']


def save_svg(path, svg):
    path.write_text("\n".join([*svg, "</g></svg>"]) + "\n")


def grid(svg, top, bottom, low, high):
    for fraction in (0, .25, .5, .75, 1):
        y = bottom - (bottom - top) * fraction
        label = low + (high - low) * fraction
        svg.append(f'<path d="M94,{y:.2f}H1010" stroke="#e0e7ef"/>')
        svg.append(f'<text x="85" y="{y + 4:.1f}" text-anchor="end">{label:,.3g}</text>')


def capacity_chart(path, records, capacities):
    subtitle = "Flink 1.20.5 · Ryzen 5600X / WSL2 · TM quota 2 / 3 GiB · run-index.csv and capacity.csv"
    svg = svg_start(1040, 485, "E1 · Measured input rates and capacity evidence", subtitle)
    svg.append('<text x="94" y="89">Actual Kafka ACK (events/s)</text>')
    top, bottom, high = 107, 396, 5000
    grid(svg, top, bottom, 0, high)

    def y(value):
        return bottom - (bottom - top) * value / high

    for index, point in enumerate(capacities):
        p = point["p"]
        x = 203 + index * 225
        svg.append(f'<text x="{x}" y="420" text-anchor="middle">P={p}</text>')
        measured = [run for run in records if run["p"] == p and run["actual"] is not None]
        for run in measured:
            color = {STABLE: COLORS[0], UNSTABLE: COLORS[1]}.get(run["status"], COLORS[4])
            if run["control_errors"]:
                color = COLORS[4]
            offset = -52 if run["phase"] == "exploration" else 14 * (run["seed"] - 42)
            fill = color if run["phase"] == "confirmation" else "white"
            label = f"{run['run_id']} · {run['phase']} · {run['status']} · {run['actual']:.2f} events/s"
            svg.append(f'<circle cx="{x + offset}" cy="{y(run["actual"]):.2f}" r="5" fill="{fill}" '
                       f'stroke="{color}" stroke-width="2"><title>{escape(label)}</title></circle>')
        if point["actual_median"] is not None:
            ym = y(point["actual_median"])
            low, upper = y(point["actual_min"]), y(point["actual_max"])
            svg.append(f'<path d="M{x + 36},{low:.2f}V{upper:.2f} M{x + 30},{ym:.2f}H{x + 42}" stroke="#20334b"/>')
            relation = "≥" if point["bound"] == "lower" else ""
            svg.append(f'<text x="{x + 47}" y="{ym + 4:.2f}">{relation}{point["actual_median"]:,.0f}</text>')
    svg.append('<text x="94" y="455">Open = exploration (90 s) · filled = confirmation (300 s) · '
               'teal = stable · orange = unstable · gray = excluded · horizontal mark = 3/3 stable median</text>')
    save_svg(path, svg)


def run_chart(directory, summary, duration):
    series = rows(directory / "derived/series.csv")
    subtasks = rows(directory / "derived/subtasks.csv")
    vertices = {}
    for row in subtasks:
        vertices.setdefault(float(row["t_s"]), {}).setdefault(row["vertex"], []).append(row)
    for row in series:
        instant = float(row["t_s"])
        for label, vertex in zip(VERTEX_LABELS, VERTICES):
            tasks = vertices.get(instant, {}).get(vertex, [])
            for field in ("bp", "busy"):
                values = [number(task[field + "_ms_s"]) for task in tasks]
                row[label + "_" + field] = max(values) if values and None not in values else None
    config = summary["config"]
    title = f"E1 · {summary['run_id']} · {summary['status']}"
    subtitle = (f"{config['phase']} · P={config['keyed_p']} · target {config['rate']:,} events/s · seed {config['seed']} · "
                f"Ryzen 5600X / WSL2 · TM quota 2 / 3 GiB · {duration}s · n=1")
    svg = svg_start(1040, 1175, title, subtitle)
    panels = [("Original event rates (events/s)", ("ack_per_s", "source_per_s", "applied_per_s", "visible_events_per_s")),
              ("Aggregate output rate (rows/s)", ("sink_input_per_s", "output_rows_per_s")),
              ("Backlog (events)", ("read_lag", "ack_minus_applied", "closed_window_residual")),
              ("Committed lag (events)", ("committed_lag",)),
              ("CPU use (CPU-seconds/s)", ("tm_cpu_cores", "kafka_cpu_cores", "client_cpu_cores", "jm_cpu_cores")),
              ("Maximum subtask Busy by vertex (ms/s)", tuple(label + "_busy" for label in VERTEX_LABELS)),
              ("Maximum subtask backpressure by vertex (ms/s)", tuple(label + "_bp" for label in VERTEX_LABELS))]
    normal = [(float(row["t_s"]), row) for row in series if 0 <= float(row["t_s"]) <= duration]
    for index, (name, fields) in enumerate(panels):
        top = 98 + index * 149
        bottom = top + 84
        data = [number(row.get(field)) for _, row in normal for field in fields]
        data = [value for value in data if value is not None]
        low, high = min([0, *data]), max([1, *data])
        if index >= 5:
            low, high = 0, 1000
        svg.append(f'<text x="94" y="{top - 9}" font-weight="bold">{name}</text>')
        grid(svg, top, bottom, low, high)
        for offset, (field, color) in enumerate(zip(fields, COLORS)):
            segments = [[]]
            last = None
            for instant, row in normal:
                value = number(row.get(field))
                if (last is not None and instant - last > 15) or value is None:
                    segments.append([])
                if value is not None:
                    x = 94 + 916 * instant / duration
                    y = bottom - (bottom - top) * (value - low) / (high - low)
                    segments[-1].append(f"{x:.2f},{y:.2f}")
                last = instant
            for segment in filter(None, segments):
                svg.append(f'<polyline fill="none" stroke="{color}" stroke-width="1.7" points="{" ".join(segment)}"/>')
            svg.append(f'<text x="{94 + 185 * offset}" y="{bottom + 37}" fill="{color}">{field}</text>')
        for part in (0, .25, .5, .75, 1):
            svg.append(f'<text x="{94 + 916 * part:.1f}" y="{bottom + 17}" text-anchor="middle">{duration * part:g}s</text>')
    save_svg(directory / "derived/e1-series.svg", svg)


def fmt(value, precision=2):
    return "N/A" if value is None else f"{value:,.{precision}f}"


def decision(records, capacities, confirmation):
    candidate = confirmation.get("candidate")
    if not candidate:
        return None
    p0, p1 = (candidate[key] for key in ("p0", "p1"))
    base, next_p = (next(point for point in capacities if point["p"] == p) for p in (p0, p1))
    upper = [run for run in records if run["phase"] == "confirmation" and run["warm_started"]
             and run["p"] == p0 and run["rate"] == candidate["rate"]]
    upper_ids = [run["run_id"] for run in upper]
    pattern_ids = [run["run_id"] for run in upper if run["status"] == UNSTABLE and run["keyed_pattern"]
                   and not run["control_errors"]]
    common_rate = None
    if base["actual_min"] is not None and next_p["actual_min"] is not None:
        common_rate = int(min(base["actual_min"] * .8, next_p["actual_min"]) // 100) * 100
    high_pairs = []
    for run in upper:
        match = next((other for other in records if other["phase"] == "confirmation" and other["warm_started"] and other["p"] == p1
                      and other["rate"] == run["rate"] and other["seed"] == run["seed"]), None)
        if (match and match["status"] == STABLE and not match["control_errors"]
                and match["actual"] and run["actual"]):
            high_pairs.append(dict(seed=run["seed"], p0=run["run_id"], p1=match["run_id"],
                                   relative_gap=abs(run["actual"] - match["actual"]) / min(run["actual"], match["actual"])))
    overload_confirmed = base["bound"] == "bracket" and len(pattern_ids) == 3
    return dict(p0=p0, p1=p1, c0=2, c1=4, operator="keyed-window", high_target=candidate["rate"],
                common_target=common_rate, overload_confirmed=overload_confirmed, exploration_ids=candidate["run_ids"],
                upper_ids=upper_ids, upper_statuses=[run["status"] for run in upper], keyed_pattern_ids=pattern_ids,
                keyed_near_limit_ids=[run["run_id"] for run in upper if run["keyed_near_limit"] and not run["control_errors"]],
                high_rate_pairs=high_pairs)


def md_table(header, values):
    return ["| " + " | ".join(row) + " |" for row in
            (header, ["---"] * len(header), *([str(value) for value in row] for row in values))]


def matched_rate_table(confirmed):
    table = []
    for rate in sorted({run["rate"] for run in confirmed}):
        groups = [[run for run in confirmed if run["p"] == p and run["rate"] == rate
                   and run["status"] == STABLE and not run["control_errors"]] for p in PARALLELISMS]
        if any(sorted(run["seed"] for run in group) != list(SEEDS) for group in groups):
            continue
        for index, p in enumerate(PARALLELISMS):
            medians = []
            for field, precision in (("actual", 2), ("applied_per_s", 2), ("tm_cores", 3), ("keyed_busy", 1)):
                values = [run[field] for run in groups[index]]
                medians.append(fmt(median(values) if None not in values else None, precision))
            table.append([f"{rate:,}", p, *medians])
    if not table:
        return []
    return ["", "## 같은 목표에서의 확증 비교", "",
            "수치는 같은 seed 집합에서 얻은 3회 중앙값이며 Busy는 run별로 가장 바쁜 keyed subtask의 평균이다.", "",
            *md_table(["목표 events/s", "P", "ACK events/s", "rawApplied events/s", "TM 사용 코어", "keyed Busy (ms/s)"], table)]


def md_report(path, records, capacities, selection):
    exploration = [run for run in records if run["phase"] == "exploration"]
    confirmed = [run for run in records if run["phase"] == "confirmation"]
    text = ["# E1 · 지속 부하 Capacity", "",
            "Flink 1.20.5, Kafka 3.9.1, Ryzen 5 5600X / WSL2, TM 1개·8 slots·2코어 상당·3 GiB. "
            "균등 1,024 key와 원본당 65,536 rounds를 유지하고 source, parse, keyed, sink Writer/Committer의 P를 함께 변경했다.",
            "", "탐색 정상 90초와 확증 정상 300초에 같은 판정 기준을 적용했다. "
            "확증은 seed 41·42·43의 fresh job이다. rate 단위는 원본 events/s이며 집계 행과 구분했다. "
            "공란과 N/A는 결측 또는 미확정이다. [원본 연결 표](run-index.csv) · [실제 입력과 경계](capacity.svg) · [수치](capacity.csv)",
            "", "## 독립 반복으로 확인한 안정점과 경계", ""]
    table = []
    for point in capacities:
        lower = "N/A"
        if point["actual_median"] is not None:
            relation = "≥" if point["bound"] == "lower" else ""
            lower = relation + fmt(point["actual_median"]) + f" [{fmt(point['actual_min'])}, {fmt(point['actual_max'])}]"
        upper = (f"{point['upper_target']:,} [{fmt(point['upper_actual_min'])}, {fmt(point['upper_actual_max'])}]"
                 if point["upper_target"] else "N/A")
        note = (f"장기 {point['next_long_target']:,} 혼재 또는 미완료" if point["next_long_target"] and not point["upper_target"]
                else "장기 상단 확보" if point["upper_target"] else "장기 상단 미확정")
        table.append([point["p"], lower, upper, fmt(point["short_unstable_target"], 0), note,
                      fmt(point["speedup"], 3), fmt(point["incremental_gain"] and point["incremental_gain"] * 100, 1),
                      fmt(point["parallel_efficiency"], 3)])
    text.extend(md_table(["전체 P", "안정 actual 중앙값 [범위]", "장기 불안정 목표 [actual 범위]",
                          "탐색 불안정 목표", "경계", "P=1 대비 speedup", "증분 개선 %", "효율"], table))
    comparable = sum(point["speedup"] is not None for point in capacities) >= 2
    text.extend(["", "Speedup은 장기 양쪽 경계가 확인된 P=1 대비 시험점 중앙값의 비율이다. "
                 "증분 개선은 인접 P의 안정 중앙값 비율에서 1을 뺀 값이며 효율은 speedup을 P 비율로 나눈 값이다.",
                 "동일 기준으로 둔화를 비교할 수 있는 경계 점 수가 " + ("확보됐다." if comparable else "부족하다. 둔화는 미관측이다."),
                 "", "## P × 목표 입력률", ""])
    codes = {STABLE: "S", UNSTABLE: "U", "INVALID": "I", "INVALID_CORRECTNESS": "I", "ABORTED": "A"}
    for stage, runs in (("탐색", exploration), ("확증", confirmed)):
        text.extend([f"### {stage}", ""])
        by_rate = []
        for rate in sorted({run["rate"] for run in runs}):
            cells = []
            for p in PARALLELISMS:
                trials = [run for run in runs if (p, rate) == (run["p"], run["rate"])]
                cells.append(" / ".join("I" if run["control_errors"] and run["status"] in (STABLE, UNSTABLE)
                                        else codes[run["status"]] for run in trials) or "—")
            by_rate.append([f"{rate:,}", *cells])
        text.extend(md_table(["목표 events/s", "P=1", "P=2", "P=4", "P=8"], by_rate))
        text.append("")
    text.append("S 안정 · U 불안정 · I 무효 · A 중단 · — 미실행. 각 확증 칸은 seed 순서다.")
    text.extend(matched_rate_table(confirmed))
    text.extend([
                 "", "## 병목과 E2 조건", "",
                 "pilot relay의 최저 실제 입력률은 5,999.78 events/s였다. 4,700 상한 대비 여유가 있지만 E1의 집계 graph에서 "
                 "keyed와 sink의 BP, 회복 여부, source·출력 진척, broker/client CPU를 함께 확인한다. "
                 "TM CPU와 vertex의 Busy는 각각 실소비 CPU와 작업 시간을 나타낸다."])
    if selection:
        diagnostics = [run for run in confirmed if run["run_id"] in selection["upper_ids"]]
        text.extend(["", f"E2 후보는 `{selection['operator']}`, C0/C1={selection['c0']}/{selection['c1']}코어 상당, "
                     f"P0/P1={selection['p0']}/{selection['p1']}이다. 공통 목표 {fmt(selection['common_target'], 0)}, "
                     f"고부하 후보 {fmt(selection['high_target'], 0)} events/s다. "
                     f"장기 상단 후보에서 keyed 포화 패턴을 보인 불안정 시도는 "
                     f"{len(selection['keyed_pattern_ids'])}/{len(diagnostics)}건이다. "
                     f"선정 근거 탐색 ID는 {', '.join(selection['exploration_ids'])}다.", ""])
        text.extend(md_table(["상단 후보 run", "상태", "ACK / rawApplied", "read backlog 기울기", "TM CPU / throttle회/s",
                              "keyed Busy (ms/s)", "source / parse BP (ms/s)", "keyed / writer / committer BP (ms/s)"],
                             [[run["run_id"], run["status"], f"{fmt(run['actual'])} / {fmt(run['applied_per_s'])}",
                               fmt(run["read_lag_slope"]), f"{fmt(run['tm_cores'])} / {fmt(run['throttle_s'])}",
                               fmt(run["keyed_busy"], 0), f"{fmt(run['source_bp'], 0)} / {fmt(run['parse_bp'], 0)}",
                               " / ".join(fmt(run[key + "_bp"], 0) for key in ("keyed", "writer", "committer"))]
                              for run in diagnostics]))
        text.extend(["", "E2는 keyed P만 변경하는 조건과 전체 P를 변경하는 조건을 비교한다."])
    else:
        text.extend(["", "대표 상단 및 E2 병목·기준 P의 확증 근거가 아직 확보되지 않았다."])
    text.extend(["", "## 실행 근거", "",
                 "시계열은 정상 구간의 실제 ACK·source·처리 완료·출력, 읽기와 커밋 lag, 완료 대기, CPU 및 vertex별 최대 Busy/BP를 담는다. "
                 "run별 수치와 정합성은 해당 run 폴더의 요약 및 `e1-result.json`에 있다.", ""])
    links = []
    for run in records:
        relative = Path("../..") / run["phase"] / run["run_id"]
        detail = f"[원본]({relative}/raw/) · [manifest]({relative}/manifest.json) · [결과]({relative}/derived/e1-result.json)"
        if (manifest_dir(run) / "derived/e1-series.svg").exists():
            detail += f" · [시계열]({relative}/derived/e1-series.svg)"
        status = run["status"]
        if run["control_errors"] and status in (STABLE, UNSTABLE):
            status += " · 비교 제외"
        links.append([run["run_id"], run["phase"], run["p"], run["rate"], run["seed"], status, detail])
    text.extend(md_table(["Run ID", "구간", "P", "목표", "Seed", "상태", "증거"], links))
    path.write_text("\n".join(text) + "\n")


def main():
    campaign = LOCK_ROOT / "e1"
    output = campaign / "derived"
    output.mkdir(exist_ok=True)
    plan = read_json(campaign / "exploration-plan.json")
    plan_path = campaign / "confirmation-plan.json"
    confirmation = read_json(plan_path) if plan_path.exists() else {}
    records = [summarize(run, plan) for stage in STAGES for run in points(campaign, stage)]
    capacities = capacity(records)
    selection = decision(records, capacities, confirmation)
    write_csv(output / "run-index.csv", records)
    write_csv(output / "capacity.csv", capacities)
    capacity_chart(output / "capacity.svg", records, capacities)
    md_report(output / "report.md", records, capacities, selection)
    evidence = dict(reports=len(records), raw_hashes=sum(run["raw_hash_count"] for run in records),
                    published=sum(run["warm_started"] for run in records), capacity=capacities, e2=selection,
                    analysis_command="python3 scripts/e1_report.py",
                    report_sha256=sha(ROOT / "scripts/e1_report.py"),
                    run_reasons={run["run_id"]: run["reasons"] + run["control_errors"] for run in records
                                 if run["control_errors"] or run["reasons"]})
    (output / "evidence.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(f"Verified {evidence['raw_hashes']} raw files across {len(records)} attempts. Report: {output / 'report.md'}")


if __name__ == "__main__":
    main()
