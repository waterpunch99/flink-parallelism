"""Rebuild hot-key comparisons and E4 reference conditions from E3 measurements."""

import argparse
from collections import Counter, defaultdict
from html import escape
from itertools import combinations
import json
from math import ceil, log10
from statistics import mean, median, pstdev

from analyze import analyze, counter_delta, number, rows, write_csv
from e1 import SEEDS, STABLE, UNSTABLE, keyed_pattern, manifest_dir, published, read_json, report_reasons
from e1_report import COLORS, VERTICES, grid, save_svg, svg_start
from e2_controls import raw_checksums
from e2_report import cpu_metrics
from e3 import CAMPAIGN, CELLS, condition, label
from e3_controls import audit_run, load_samples

SOURCE, PARSE, KEYED, WRITER, COMMITTER = VERTICES
LATENCY = ("ingest_to_apply", "window_to_visibility")
BACKLOG = ("read_lag", "committed_lag", "ack_minus_applied", "closed_window_residual")
CONFIRMATION = tuple(condition(hot, p, 41, "confirmation")["cell"] for hot, p in CELLS)


def imbalance(values):
    if not values or None in values or mean(values) <= 0:
        return dict(cv=None, max_mean=None)
    average = mean(values)
    return dict(cv=pstdev(values) / average, max_mean=max(values) / average)


def fmt(value, precision=2):
    return "N/A" if value is None else f"{value:,.{precision}f}"


def rate(series, field, duration):
    change = counter_delta(series, field, duration)
    return None if change is None else change / duration


def numeric_series(data, fields, fresh):
    return [dict(t_s=float(row["t_s"]), **{field: number(row.get(field)) for field in fields})
            for row in data if float(row["t_s"]) in fresh]


def summarize(run, plan, regenerate):
    directory = manifest_dir(run)
    raw, derived = directory / "raw", directory / "derived"
    manifest = read_json(directory / "manifest.json")
    phases = manifest.get("phases_ms", {})
    record = dict(run, reasons=report_reasons(run["reasons"]), published=published(run),
                  manifest=str((directory / "manifest.json").relative_to(CAMPAIGN.parent.parent)),
                  raw_files=len(manifest["raw_sha256"]), **phases, errors=[])
    if run["status"] not in (STABLE, UNSTABLE):
        if raw_checksums(raw) != manifest["raw_sha256"]:
            raise ValueError(f"Raw SHA-256 mismatch: {directory}")
        record["errors"] = ["invalid attempt"]
        return record, [], [], [], None

    try:
        evidence = audit_run(run, plan)
    except (ValueError, RuntimeError, OSError, KeyError) as error:
        record["errors"].append(str(error))
        return record, [], [], [], None
    summary = analyze(directory, manifest) if regenerate else read_json(derived / "summary.json")
    if (summary["status"], summary["reasons"]) != (run["status"], run["reasons"]):
        raise ValueError(f"Recomputed common verdict differs from sealed result: {directory}")
    config = manifest["config"]
    duration = config["measure"]
    time_rows = rows(derived / "series.csv")
    fresh = {float(row["t_s"]) for row in time_rows if row["clock_fresh"] == "True"}
    ack, mapped, splits = (evidence[key] for key in ("ack", "mapping", "splits"))
    key_normal, part_normal, hot_parts, offered = Counter(), Counter(), Counter(), Counter()
    for row in ack:
        key, partition, measured = (row[name] for name in ("key", "partition", "measure_acks"))
        key_normal[key] += measured
        part_normal[partition] += measured
        if key == 0:
            hot_parts[partition] += measured
    info = {key: run[key] for key in ("run_id", "phase", "cell", "seed", "hot", "keyed_p")}
    measure_acks = sum(part_normal.values())
    for key, row in mapped.items():
        offered[row["observed_subtask"]] += key_normal[key]
    keys = [dict(info, **mapped[key], measure_acks=key_normal[key],
                 share=key_normal[key] / measure_acks) for key in sorted(mapped)]
    offsets = numeric_series(time_rows, [f"p{p}_read_next" for p in splits], fresh)
    partitions = [dict(info, partition=p, source_task=task, ack_per_s=part_normal[p] / duration,
                       key0_per_s=hot_parts[p] / duration, key0_share=hot_parts[p] / part_normal[p] if part_normal[p] else None,
                       read_per_s=rate(offsets, f"p{p}_read_next", duration))
                  for p, task in sorted(splits.items())]

    source_offered = Counter()
    for p, task in splits.items():
        source_offered[task] += part_normal[p]
    by_task = defaultdict(list)
    for row in rows(derived / "subtasks.csv"):
        instant = float(row["t_s"])
        if instant in fresh:
            by_task[row["vertex"], int(row["subtask"])].append(
                dict(t_s=instant, **{field: number(row.get(field)) for field in
                                     ("records_in", "records_out", "busy_ms_s", "bp_ms_s")}))
    hot_task = mapped[0]["observed_subtask"]
    vertices = defaultdict(dict)
    tasks = []
    mapping = (range(run["source_p"]), range(run["source_p"]), range(run["keyed_p"]),
               range(run["sink_p"]), range(run["sink_p"]))
    for vertex, indexes in zip(VERTICES, mapping):
        for task in indexes:
            samples = by_task[vertex, task]
            normal = [row for row in samples if 0 <= row["t_s"] < duration]
            counts = {stat: [row[stat] for row in normal if row[stat] is not None]
                      for stat in ("busy_ms_s", "bp_ms_s")}
            raw_offered = {KEYED: offered, SOURCE: source_offered, PARSE: source_offered}.get(vertex)
            row = dict(info, vertex=vertex, subtask=task, hot_owner=vertex == KEYED and task == hot_task,
                       input_per_s=rate(samples, "records_out" if vertex == SOURCE else "records_in", duration),
                       offered_per_s=None if raw_offered is None else raw_offered[task] / duration,
                       **{stat: mean(values) if values else None for stat, values in counts.items()},
                       **{stat + "_n": len(values) for stat, values in counts.items()})
            vertices[vertex][task] = row
            tasks.append(row)

    observed_resources = load_samples(raw)
    normal_resources = [row for row in observed_resources if phases["warm_until"] <= row["wall_ms"] < phases["measure_until"]]
    record.update(actual=summary["actual_input_eps"], verified_events=summary["correctness"]["reflected"],
                  checkpoint_n=summary["checkpoints_completed_during_measure"],
                  checkpoint_failed=summary["checkpoints_failed"], key0_group=mapped[0]["key_group"],
                  key0_subtask=hot_task, key0_share=key_normal[0] / measure_acks,
                  key0_colocated_keys=sum(row["observed_subtask"] == hot_task for row in mapped.values()) - 1,
                  key0_same_group_keys=sum(row["key_group"] == mapped[0]["key_group"] for row in mapped.values()) - 1,
                  populated_key_groups=len({row["key_group"] for row in mapped.values()}),
                  hot_input_share=None,
                  keyed_pattern=keyed_pattern(vertices),
                  windows_available_min_b=min((row["windows"]["available"] for row in normal_resources
                                               if "available" in row["windows"]), default=None),
                  vm_available_min_b=min((row["vm"]["memory"]["MemAvailable"] for row in normal_resources), default=None),
                  kafka_max_kib=max((int(row["kafka"]["kafka_disk_kib"]) for row in observed_resources
                                     if "kafka_disk_kib" in row["kafka"]), default=None),
                  **cpu_metrics(observed_resources, phases["warm_until"], duration))
    rates = summary["rates_per_second"]
    record.update({key + "_per_s": rates[key] for key in ("source", "applied", "visible_events", "output_rows")})
    for name in LATENCY:
        record.update({name + "_" + field: value for field, value in summary["latency_ms"][name].items()})
    for key in BACKLOG:
        values = [value for row in time_rows if float(row["t_s"]) in fresh and 0 <= float(row["t_s"]) < duration
                  if (value := number(row.get(key))) is not None]
        record[key + "_median"] = median(values) if values else None
        record[key + "_peak"] = max(values) if values else None
        record.update({key + "_" + field: value for field, value in summary["trends"][key].items()})
    for name, samples in (("partition_ack", [p["ack_per_s"] for p in partitions]),
                          ("source_out", [t["input_per_s"] for t in vertices[SOURCE].values()]),
                          ("keyed_in", [t["input_per_s"] for t in vertices[KEYED].values()]),
                          ("keyed_busy", [t["busy_ms_s"] for t in vertices[KEYED].values()])):
        record.update({name + "_" + key: value for key, value in imbalance(samples).items()})
    for name, vertex in zip(("source", "parse", "keyed", "writer", "committer"), VERTICES):
        for metric in ("busy_ms_s", "bp_ms_s"):
            values = [task[metric] for task in vertices[vertex].values()]
            record[f"{name}_{metric}_max"] = max(values) if None not in values else None
    keyed_rate = [t["input_per_s"] for t in vertices[KEYED].values()]
    if None not in keyed_rate and sum(keyed_rate) > 0:
        record["hot_input_share"] = keyed_rate[hot_task] / sum(keyed_rate)

    minimum_samples = ceil((duration // manifest["sample_interval_seconds"]) * .9)
    needed = ("actual", "source_per_s", "applied_per_s", "visible_events_per_s", "tm_cores",
              "ingest_to_apply_p99", "window_to_visibility_p99", "hot_input_share",
              *(f"{name}_slope" for name in BACKLOG))
    if not summary["correctness"]["pass_"] or any(record[key] is None for key in needed) or any(
            row["input_per_s"] is None or min(row["busy_ms_s_n"], row["bp_ms_s_n"]) < minimum_samples for row in tasks
    ) or any(row["read_per_s"] is None for row in partitions):
        record["errors"].append("missing task/partition metrics or failed correctness")
    detail = dict(control=evidence["control"], checkpoint_history=summary["checkpoint_history"],
                  correctness=summary["correctness"], histogram_totals=[r["all_acks"] for r in ack])
    return record, tasks, partitions, keys, detail


METRICS = ("actual", "applied_per_s", "source_per_s", "visible_events_per_s", "output_rows_per_s", "tm_cores",
           "key0_share", "hot_input_share", "partition_ack_cv", "source_out_cv", "keyed_in_cv",
           "keyed_busy_cv", "keyed_in_max_mean", "keyed_busy_max_mean", "keyed_busy_ms_s_max",
           "source_bp_ms_s_max", "parse_bp_ms_s_max", "keyed_bp_ms_s_max", "writer_bp_ms_s_max",
           *(f"{name}_{p}" for name in LATENCY for p in ("p50", "p95", "p99")),
           *(f"{name}_{stat}" for name in BACKLOG for stat in ("median", "peak", "slope")))


def valid(run):
    return run["status"] in (STABLE, UNSTABLE) and not run["errors"]


def conditions(runs):
    cells = []
    for cell in CONFIRMATION:
        selected = [r for r in runs if r["cell"] == cell and valid(r)]
        row = dict(cell=cell, n=len(selected), stable=sum(r["status"] == STABLE for r in selected),
                   unstable=sum(r["status"] == UNSTABLE for r in selected),
                   run_ids=" ".join(r["run_id"] for r in selected))
        for key in METRICS:
            values = [r[key] for r in selected if r[key] is not None]
            row[key] = median(values) if values else None
            row[key + "_min"] = min(values) if values else None
            row[key + "_max"] = max(values) if values else None
        cells.append(row)
    return cells


def comparisons(runs, details):
    index = {(r["cell"], r["seed"]): r for r in runs if valid(r)}
    result = []
    for a, b in combinations(CONFIRMATION, 2):
        for seed in SEEDS:
            if (a, seed) not in index or (b, seed) not in index:
                continue
            left, right = index[a, seed], index[b, seed]
            a_id, b_id = left["run_id"], right["run_id"]
            input_gap = abs(left["actual"] - right["actual"]) / left["actual"]
            identical = (details[a_id]["histogram_totals"] == details[b_id]["histogram_totals"]
                         if left["hot"] == right["hot"] else None)
            row = dict(a=a, b=b, seed=seed, a_run_id=a_id, b_run_id=b_id,
                       a_status=left["status"], b_status=right["status"], relative_actual_gap=input_gap,
                       matched=input_gap <= .02 and identical is not False, same_census=identical)
            for name in METRICS:
                x, y = left[name], right[name]
                row[name + "_delta"] = y - x if row["matched"] and None not in (x, y) else None
            result.append(row)
    return result


def bars(path, cells, panels, title,
         subtitle="Each bar is the median of long runs. Whiskers show the seed range. N/A = no valid data."):
    svg = svg_start(1040, 70 + 181 * len(panels), title, subtitle)
    for index, (key, caption, ceiling) in enumerate(panels):
        top = 98 + index * 181
        bottom = top + 103
        lows = [row[key + "_min"] for row in cells if row[key + "_min"] is not None]
        highs = [row[key + "_max"] for row in cells if row[key + "_max"] is not None]
        low = min(0, 1.1 * min(lows, default=0))
        high = max(ceiling or 0, max(highs, default=0) * (1 if ceiling else 1.1), 0)
        if low == high:
            high = 1
        def position(value):
            return bottom - (value - low) / (high - low) * (bottom - top)

        svg.append(f'<text x="94" y="{top-12}" font-weight="bold">{escape(caption)}</text>')
        grid(svg, top, bottom, low, high)
        zero = position(0)
        for column, row in enumerate(cells):
            x = 94 + (column + .5) * 910 / len(cells)
            value, minimum, maximum = (row[key + suffix] for suffix in ("", "_min", "_max"))
            if value is not None:
                y, low_y, high_y = map(position, (value, minimum, maximum))
                svg.append(f'<rect x="{x-18}" y="{min(y, zero):.2f}" width="36" height="{abs(zero-y):.2f}" '
                           f'fill="{COLORS[column]}" opacity=".82"/>')
                svg.append(f'<path d="M{x},{low_y:.2f}V{high_y:.2f}m-7,0h14M{x-7},{low_y:.2f}h14" stroke="#20334b"/>')
            label = row.get("display") or display(row["cell"])
            svg.append(f'<text x="{x}" y="{bottom+18}" text-anchor="middle">{escape(label)} · n={row["n"]}</text>')
            svg.append(f'<text x="{x}" y="{bottom+35}" text-anchor="middle">{fmt(value)}</text>')
    save_svg(path, svg)


def display(cell):
    hot, p = cell.split("-p")
    description = {"h0": "Uniform", "h50": "50% hot", "h80": "80% hot"}[hot]
    return f"{description} · P={p}"


def label_row(svg, y, columns):
    for x, value in columns:
        svg.append(f'<text x="{x}" y="{y}" text-anchor="middle">{escape(str(value))}</text>')


def heatmap(path, records, cells, entities, metrics, title, subtitle, cell_label=display):
    height = 88 + len(cells) * (30 + 26 * len(entities))
    width = 1080
    svg = svg_start(width, height, title, subtitle)
    first = 220
    span = 810 / len(metrics)
    for i, (key, caption, _) in enumerate(metrics):
        label_row(svg, 78, [(first + (i + .5) * span, caption)])
    for index, cell in enumerate(cells):
        top = 101 + index * (30 + 26 * len(entities))
        svg.append(f'<text x="48" y="{top}" font-weight="bold">{escape(cell_label(cell))}</text>')
        grouped = defaultdict(list)
        for row in records:
            if row["cell"] == cell:
                grouped[row["entity"]].append(row)
        for j, label_text in enumerate(entities):
            bucket = grouped.get(label_text, [])
            y = top + 21 + j * 26
            emphasized = any(row.get("hot_owner", False) for row in bucket)
            marker = "  ← key 0" if emphasized else ""
            svg.append(f'<text x="58" y="{y+3}" fill="#20334b">{escape(label_text + marker)}</text>')
            for i, (field, caption, scale) in enumerate(metrics):
                values = [item[field] for item in bucket if item.get(field) is not None]
                middle = median(values) if values else None
                opacity = .05 if middle is None else .10 + .66 * min(1, max(0, middle / scale))
                fill = "#bc5525" if emphasized else "#087c83"
                x = first + i * span
                svg.append(f'<rect x="{x+2:.0f}" y="{y-14}" width="{span-4:.0f}" height="21" rx="3" '
                           f'fill="{fill}" opacity="{opacity:.3f}"><title>{escape(caption)} · '
                           f'n={len(values)} · [{fmt(min(values) if values else None)}, '
                           f'{fmt(max(values) if values else None)}]</title></rect>')
                label_row(svg, y + 2, [(x + span / 2, fmt(middle))])
    save_svg(path, svg)


def key_histogram(path, keys):
    svg = svg_start(1040, 395, "E3 · Key histogram by key ID",
                    "Median normal-window ACK share for each key. P=2 long runs. Log scale; full counts in keys.csv.")
    low, high = 100, 330
    for exp in range(-5, 1):
        y = high - (exp + 5) / 5 * (high - low)
        svg.append(f'<path d="M94,{y:.1f}H1010" stroke="#e0e7ef"/>')
        label_row(svg, y + 4, [(56, f"{100 * 10.0 ** exp:g}%")])
    for position, key in enumerate((0, 256, 512, 768, 1023)):
        label_row(svg, 351, [(94 + position * 916 / 4, key)])
    for index, hot in enumerate((0, 50, 80)):
        counts = defaultdict(list)
        for row in keys:
            if row["cell"] == f"h{hot}-p2" and row["share"] > 0:
                counts[row["key"]].append(row["share"])
        if not counts:
            continue
        coordinates = []
        for key in range(1024):
            if counts[key]:
                x = 94 + key * 916 / 1023
                y = high - (log10(median(counts[key])) + 5) / 5 * (high - low)
                coordinates.append(f"{x:.2f},{y:.2f}")
        svg.append(f'<polyline points="{" ".join(coordinates)}" fill="none" stroke="{COLORS[index]}" opacity=".8"/>')
        svg.append(f'<text x="{94 + index * 170}" y="375" fill="{COLORS[index]}">{escape(display(f"h{hot}-p2"))}</text>')
    save_svg(path, svg)


def charts(out, cells, tasks, partitions, keys, pairs):
    present_cells = [row["cell"] for row in cells if row["n"]]
    if not present_cells:
        return
    if any(row["cell"] in ("h0-p2", "h50-p2", "h80-p2") for row in keys):
        key_histogram(out / "keys.svg", keys)
    heatmap(out / "keyed-subtasks.svg", [dict(row, entity=f"Subtask {row['subtask']}") for row in tasks
                                       if row["vertex"] == KEYED],
            present_cells, [f"Subtask {i}" for i in range(4)],
            (("input_per_s", "Input records/s", 4700), ("offered_per_s", "Mapped ACK/s", 4700),
             ("busy_ms_s", "Busy (ms/s)", 1000), ("bp_ms_s", "Backpressure (ms/s)", 1000)),
            "E3 · Keyed subtask load", "Median across available seeds. Key 0 is observed in a single task per run.")
    heatmap(out / "source-subtasks.svg", [dict(row, entity=f"Subtask {row['subtask']}") for row in tasks
                                         if row["vertex"] == SOURCE],
            present_cells, [f"Subtask {i}" for i in range(4)],
            (("input_per_s", "Emitted records/s", 1500), ("offered_per_s", "Assigned Kafka ACK/s", 1500),
             ("busy_ms_s", "Busy (ms/s)", 1000), ("bp_ms_s", "Backpressure (ms/s)", 1000)),
            "E3 · Kafka source subtask load", "Four source tasks for all conditions. Each task owns two partitions.")
    heatmap(out / "partitions.svg", [dict(row, entity=f"Partition {row['partition']}") for row in partitions],
            present_cells, [f"Partition {i}" for i in range(8)],
            (("ack_per_s", "Kafka ACK/s", 650), ("read_per_s", "Flink records read/s", 650),
             ("key0_per_s", "Key 0 ACK/s", 650), ("key0_share", "Key 0 share (0–1)", 1)),
            "E3 · Kafka partition load", "Broker ACK metadata and Flink currentOffset. Source owners are in partitions.csv.")
    bars(out / "throughput.svg", cells, [(field, title, 5000) for field, title in
         (("actual", "Kafka ACK (events/s)"), ("source_per_s", "Source emitted (events/s)"),
          ("applied_per_s", "Applied (events/s)"), ("visible_events_per_s", "Visible (events/s)"))], "E3 · Throughput")
    bars(out / "latency.svg", cells, [(f"{metric}_{p}", f"{title} {p} (ms)", None)
                                      for metric, title in zip(LATENCY, ("Ingest to apply", "Window to visibility"))
                                      for p in ("p50", "p95", "p99")], "E3 · Latency percentiles")
    bars(out / "backlog.svg", cells, [(field + "_median", title + " (events)", None) for field, title in
         zip(BACKLOG, ("Kafka read backlog", "Committed offset lag", "ACK minus applied", "Closed-window residual"))],
         "E3 · Backlog and offset lag")
    bars(out / "imbalance.svg", cells, [(field, title, scale) for field, title, scale in
         (("key0_share", "Key 0 ACK share", 1), ("hot_input_share", "Keyed task with key 0: input share", 1),
          ("partition_ack_cv", "Kafka partition ACK rate CV", None), ("source_out_cv", "Source output rate CV", None),
          ("keyed_in_cv", "Keyed subtask input rate CV", 2), ("keyed_busy_cv", "Keyed subtask Busy CV", 2))],
         "E3 · Where the input concentrates")
    panels = [(field + "_delta", title, None) for field, title in (
        ("applied_per_s", "Applied (events/s)"), ("keyed_busy_ms_s_max", "Maximum keyed Busy (ms/s)"),
        ("hot_input_share", "Input share of key 0's subtask (0–1)"),
        ("ingest_to_apply_p99", "Ingest to apply p99 (ms)"), ("read_lag_median", "Median Kafka read backlog (events)"))]
    changes = []
    for hot, name in ((0, "Uniform"), (80, "80% hot")):
        left = f"h{hot}-p2"
        selected = [row for row in pairs if row["a"] == left and row["b"] == f"h{hot}-p4" and row["matched"]]
        change = dict(cell=left, display=name, n=len(selected))
        for field, _, _ in panels:
            values = [row[field] for row in selected if row[field] is not None]
            change.update({field + suffix: aggregate(values) if values else None for suffix, aggregate in
                           (("", median), ("_min", min), ("_max", max))})
        changes.append(change)
    bars(out / "parallelism.svg", changes, panels, "E3 · Changing keyed P from 2 to 4 · paired differences")


def handoff(runs, pairs, complete):
    group = {(r["cell"], r["seed"]): r for r in runs if valid(r)}
    comparable = {(p["a"], p["b"], p["seed"]): p["matched"] for p in pairs}
    limited = {}
    for p in (2, 4):
        signatures = []
        for seed in SEEDS:
            cold = group.get((f"h0-p{p}", seed), {})
            hot = group.get((f"h80-p{p}", seed), {})
            backlog = any(reason in ("growing read_lag", "growing ack_minus_applied", "processing/actual input < 0.99")
                          for reason in hot.get("reasons", []))
            if cold.get("status") == STABLE and hot.get("status") == UNSTABLE and hot["keyed_pattern"] and backlog and (
                    comparable.get((f"h0-p{p}", f"h80-p{p}", seed))):
                signatures.append(hot["run_id"])
        limited[p] = signatures
    return dict(state="READY" if complete else "PENDING",
                evaluation=("replicated keyed capacity constraint" if any(len(ids) == len(SEEDS) for ids in limited.values())
                            else "exploratory performance and cost comparison") if complete else None,
                support=limited, hot_ppm=800000, source_p=4, keyed_p=[2, 4], sink_p=1, cpu=2,
                workload=dict(mode="aggregate", target_events_per_s=4700, key_cardinality=1024,
                              payload_bytes=128, rounds=65536, window_ms=5000, latency_sample=1024,
                              kafka_partitions_per_topic=8, routing="id modulo 8", seeds=SEEDS,
                              warm_measure_tail_s=[90, 300, 10]),
                actual=[dict(run_id=r["run_id"], keyed_p=r["keyed_p"], seed=r["seed"], events_per_s=r["actual"])
                        for r in runs if r["hot"] == 800000 and valid(r)])


def report(out, gate, runs, cells, pairs, decision):
    valid_runs = [r for r in runs if valid(r)]
    lines = [f"# E3 · Hot Key · {gate}", "",
             "[사전 프로토콜](../../../docs/HOT-KEY-PROTOCOL.md) · [배정](../plan.json) · [실행 일지](../exploration.jsonl) · "
             "[장기 일지](../confirmation.jsonl) · [run별 수치](run-index.csv) · [셀별 중앙값과 범위](cells.csv) · "
             "[seed별 비교](pairs.csv) · [검증 및 E4 기준 조건](evidence.json)", "",
             f"검증이 완료된 실행 {len(valid_runs)}/{len(runs)}회. 확증 구간은 300초다. "
             "TM quota 2코어 상당, Source/Parse P=4, Writer/Committer P=1이다.", "",
             "| 조건 | 안정/유효 | ACK/s | 적용/s | key 0 ACK 비율 | key 0 보유 subtask의 입력 비율 | Kafka CV | Source CV | Keyed 입력 CV | Keyed 최대 평균 Busy (ms/s) |",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for row in cells:
        metrics = [fmt(row[key], 4 if key.endswith("_cv") else 2) for key in ("actual", "applied_per_s")]
        metrics += [fmt(row[key] * 100, 2) + "%" if row[key] is not None else "N/A"
                    for key in ("key0_share", "hot_input_share")]
        metrics += [fmt(row[key], 4) for key in ("partition_ack_cv", "source_out_cv", "keyed_in_cv")]
        metrics += [fmt(row["keyed_busy_ms_s_max"], 1)]
        lines.append("| " + " | ".join([display(row["cell"]), f"{row['stable']}/{row['n']}", *metrics]) + " |")
    if any(row["n"] for row in cells):
        lines += ["", "### 시각화", "",
                  "- [Kafka partition별 부하](partitions.svg)와 [Source subtask별 처리](source-subtasks.svg).",
                  "- [Keyed subtask별 입력·Busy·BP](keyed-subtasks.svg), [단계별 집중 및 CV](imbalance.svg). "
                  "[key별 histogram과 매핑](keys.csv) · [subtask 수치](tasks.csv) · [partition 수치와 소유권](partitions.csv)",
                  "- [전체 처리량](throughput.svg) · [처리/가시성 p50·p95·p99](latency.svg) · [backlog와 committed lag](backlog.svg) · "
                  "[seed별 P 증가 효과](parallelism.svg)."]
        if (out / "keys.svg").exists():
            lines.append("- [P=2의 실제 key histogram](keys.svg).")
    lines += ["", "### 병목 판정과 E4 기준 조건", ""]
    if decision["state"] == "READY":
        max_gap = max(row["relative_actual_gap"] for row in pairs)
        lines.append(f"30개 seed 쌍에서 실제 입력률의 최대 상대 차이는 {max_gap:.5%}다.")
        unstable = [row for row in valid_runs if row["phase"] == "confirmation" and row["status"] == UNSTABLE]
        for run in unstable:
            target = f"../../{run['phase']}/{run['run_id']}/manifest.json"
            lines.append(f"장기 {display(run['cell'])} seed {run['seed']}는 유효 불안정이다. "
                         f"공통 판정 사유는 {' / '.join(run['reasons'])}이다. [{run['run_id']}]({target})")
        if any(len(ids) == len(SEEDS) for ids in decision["support"].values()):
            lines.append("같은 P의 균등군과 대조해 반복된 hot key capacity 제한을 확인했다. "
                         "귀속 근거 run과 실제 입력률은 evidence.json에 있다.")
        else:
            lines.append("키 집중을 관측했다. 4,700 events/s 시험에서 사전 정의한 반복 capacity 제한 근거는 확보하지 못했다. "
                         "이 범위의 관측을 바탕으로 E4는 같은 부하에서 집계 구조별 비용과 성능을 비교한다.")
        lines.append("최대 지속 capacity는 N/A다. E4의 기준 조건은 80%·P=2/4이며 CPU quota, 입력률, workload를 고정한다.")
        for p in decision["keyed_p"]:
            rates = [row["events_per_s"] for row in decision["actual"] if row["keyed_p"] == p]
            lines.append(f"- 80%·P={p}의 ACK/s 중앙값과 범위는 {fmt(median(rates), 3)} "
                         f"[{fmt(min(rates), 3)}–{fmt(max(rates), 3)}]다.")
    else:
        lines.append("E4 기준 조건을 정하는 데 필요한 확증 또는 계획 대조 결과가 부족하다.")
    lines += ["", "### 실행 원본", ""]
    for run in runs:
        path = manifest_dir(run)
        base = f"../../{run['phase']}/{run['run_id']}"
        traces = f" · [시간 추세]({base}/derived/run.svg) · [정상 판정]({base}/derived/summary.json)" if (
            path / "derived/run.svg").exists() else ""
        lines.append(f"- {run['phase']} {run['cell']} seed {run['seed']} · {run['status']} · "
                     f"[{run['run_id']}]({base}/manifest.json){traces}")
    (out / "report.md").write_text("\n".join(lines) + "\n")


def recorded_trials(phase, include_pending):
    path = CAMPAIGN / f"{phase}.jsonl"
    result, pending = [], None
    for line in path.read_text().splitlines() if path.exists() else []:
        entry = json.loads(line)
        if entry["event"] == "launch":
            if pending is not None:
                raise ValueError(f"Two concurrent launches in {path}")
            pending = entry["condition"]
        elif entry["event"] == "result":
            if pending is None or any(entry.get(key) != value for key, value in pending.items()):
                raise ValueError(f"Result does not match launch in {path}")
            result.append(entry)
            pending = None
    if pending is not None and not include_pending:
        raise ValueError(f"Unsealed launch in {path}")
    return result, pending


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--regenerate", action="store_true", help="Recompute the common verdict from raw measurements")
    parser.add_argument("--in-progress", action="store_true", help="Allow a trailing launch with a result still pending")
    opts = parser.parse_args()
    plan = read_json(CAMPAIGN / "plan.json")
    runs, tasks, keys, partitions, details = [], [], [], [], {}
    active = []
    for phase in ("exploration", "confirmation"):
        observed, pending = recorded_trials(phase, opts.in_progress)
        if pending is not None:
            active.append(pending)
        for run in observed:
            record, vertex_rows, partition_rows, key_rows, detail = summarize(run, plan, opts.regenerate)
            runs.append(record)
            tasks.extend(vertex_rows)
            partitions.extend(partition_rows)
            keys.extend(key_rows)
            if detail:
                details[run["run_id"]] = detail
    long = [r for r in runs if r["phase"] == "confirmation"]
    cells, pairs = conditions(long), comparisons(long, details)
    ordered = all([label(r) for r in runs if r["phase"] == phase and r["published"]]
                  == [label(r) for r in trials] for phase, trials in plan["order"].items())
    complete = not active and ordered and all(valid(r) for r in runs if r["published"]) and len(pairs) == 30 and all(
        row["matched"] for row in pairs)
    gate = "PASS" if complete else "PARTIAL"
    decision = handoff(long, pairs, complete)
    out = CAMPAIGN / "derived"
    out.mkdir(exist_ok=True)
    for name, table in (("run-index", runs), ("tasks", tasks), ("partitions", partitions), ("keys", keys),
                        ("cells", cells), ("pairs", pairs)):
        write_csv(out / (name + ".csv"), table)
    serializable = {key: {k: v for k, v in value.items() if k != "histogram_totals"} for key, value in details.items()}
    (out / "evidence.json").write_text(json.dumps(dict(gate=gate, published_order_matches=ordered, runs=serializable,
                                                       pending=active, handoff=decision), indent=2, allow_nan=False) + "\n")
    long_ids = {r["run_id"] for r in long if valid(r)}
    charts(out, cells, [r for r in tasks if r["run_id"] in long_ids], [r for r in partitions if r["run_id"] in long_ids],
           [r for r in keys if r["run_id"] in long_ids], pairs)
    report(out, gate, runs, cells, pairs, decision)
    print(f"E3 {gate}, {sum(valid(r) for r in long)}/15 valid confirmation runs. {out}")
    return int(not complete)


if __name__ == "__main__":
    raise SystemExit(main())
