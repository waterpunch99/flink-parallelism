"""Rebuild E4 comparisons using the measured physical graph and per-run counters."""
import argparse
from collections import defaultdict
from itertools import combinations
from statistics import mean, median

from analyze import number, rows, write_csv
from e1 import read_json
from e2_controls import load_samples, raw_checksums
from e2_report import cpu_metrics, per_record_metrics
from e3_report import bars, fmt, heatmap, imbalance, rate
from e4 import CAMPAIGN, VARIANTS, attempts, audit_trial, event_counts
from run import LOCK_ROOT, sha

RAW_STAGE = dict(A="keyed-window", B="keyed-window", C="salted-partial", D="local-partial")
PLOTS = {
    "throughput": [("actual", "Kafka ACK (original events/s)"), ("applied", "Original applications/s"),
                   ("visible", "Visible events/s, weighted by final count"), ("stable", "Stable runs (fraction)")],
    "latency": [(f"{stage}_{p}", f"{caption} {p} (ms)") for stage, caption in
                [("apply", "Send to application"), ("visibility", "Window end to visible row")]
                for p in ("p50", "p95", "p99")],
    "skew": [("input_cv", "Raw work stage subtask input CV"), ("busy_cv", "Raw work stage busy CV"),
             ("busy_max", "Busiest raw work subtask (ms/s)"), ("merge_busy", "Busiest merge subtask (ms/s)")],
    "state": [("active", "Open buckets, partial and final stages combined"), ("checkpoint", "Full checkpoint (KiB)"),
              ("checkpoint_ms", "Checkpoint duration (ms)"), ("memory", "TM cgroup memory (MiB)")],
    "cost": [("cpu", "TM CPU-seconds per million applied"), ("local", "All Flink edge local bytes/applied"),
             ("remote", "All Flink edge remote bytes/applied"), ("hash_records", "Hash-edge records/applied"),
             ("hash_bytes", "Hash-edge bytes/applied"), ("partials", "Partial flush / merge input (records/s)")],
}


def avg(values, function=mean):
    values = [x for x in values if x is not None]
    return function(values) if values else None


def describe(trial, plan, path, regenerate):
    m = read_json(path)
    raw, derived = path.parent / "raw", path.parent / "derived"
    control = audit_trial(trial, plan, path, regenerate=regenerate)
    s = read_json(derived / "summary.json")
    if (s["status"], s["reasons"]) != (m["benchmark_state"], m["reasons"]):
        raise ValueError("Common verdict changed after regeneration")
    v = trial["variant"]
    info = dict(variant=v, seed=trial["seed"], run_id=m["run_id"])
    duration = m["config"]["measure"]
    phases = m["phases_ms"]
    timeline = rows(derived / "series.csv")
    fresh = {float(r["t_s"]) for r in timeline if r["clock_fresh"] == "True"}
    normal = [r for r in timeline if float(r["t_s"]) in fresh and 0 <= float(r["t_s"]) < duration]
    by_task = defaultdict(list)
    for row in rows(derived / "subtasks.csv"):
        if float(row["t_s"]) in fresh:
            by_task[row["vertex"], int(row["subtask"])].append(
                {key: number(row[key]) for key in ("t_s", "records_in", "records_out", "busy_ms_s",
                                                   "bp_ms_s", "active_key_windows")})
    tasks = []
    for (vertex, task), samples in sorted(by_task.items()):
        points = [r for r in samples if 0 <= r["t_s"] < duration]
        tasks.append(dict(info, vertex=vertex, subtask=task, input_eps=rate(samples, "records_in", duration),
                          output_eps=rate(samples, "records_out", duration),
                          **{key: avg(r[key] for r in points) for key in ("busy_ms_s", "bp_ms_s", "active_key_windows")}))
    task_set = [r for r in tasks if r["vertex"] == RAW_STAGE[v]]
    merge = [r for r in tasks if r["vertex"] == "global-merge"]
    ck = [c for c in s["checkpoint_history"] if c["status"] == "COMPLETED" and
          phases["warm_until"] <= c["latest_ack_timestamp"] <= phases["measure_until"]]
    rates = s["rates_per_second"]
    edges = []
    for source, target, strategy, _ in control["edges"]:
        edge = dict(info, source=source, target=target, strategy=strategy)
        for k, amount in s["shuffle_during_measure"][target].items():
            edge[k + "_per_s"] = None if amount is None else amount / duration
            edge[k + "_per_event"] = None if amount is None else amount / (duration * rates["applied"])
        edges.append(edge)
    cpu = cpu_metrics(load_samples(raw), phases["warm_until"], duration)
    cost = per_record_metrics(rates["applied"], 2, cpu["tm_cores"])
    def edge_sum(field, subset):
        values = [e[field] for e in subset]
        return sum(values) if None not in values else None
    hashed = [e for e in edges if e["strategy"] == "HASH"]
    hash_local, hash_remote = (edge_sum(k + "_per_event", hashed) for k in ("local_bytes", "remote_bytes"))
    summary = dict(info, status=s["status"], reasons=s["reasons"], stable=int(s["status"] == "VALID_STABLE"),
                   actual=s["actual_input_eps"], applied=rates["applied"], visible=rates["visible_events"],
                   cpu=cost["tm_cpu_seconds_per_million"], used_cores=cpu["tm_cores"],
                   input_cv=imbalance([r["input_eps"] for r in task_set])["cv"],
                   busy_cv=imbalance([r["busy_ms_s"] for r in task_set])["cv"],
                   busy_max=avg((r["busy_ms_s"] for r in task_set), max),
                   merge_busy=avg((r["busy_ms_s"] for r in merge), max),
                   partials=edge_sum("records_in_per_s", [e for e in edges if e["target"] == "global-merge"])
                   if merge else None, active=avg(number(r["active_key_windows"]) for r in normal),
                   checkpoint=avg((c["state_size"]/1024 for c in ck), median),
                   checkpoint_ms=avg((c["end_to_end_duration"] for c in ck), median),
                   checkpoints=len(ck), failed_checkpoints=s["checkpoints_failed"],
                   memory=avg(number(r["tm_memory_b"])/2**20 for r in normal if r["tm_memory_b"]),
                   local=edge_sum("local_bytes_per_event", edges), remote=edge_sum("remote_bytes_per_event", edges),
                   hash_records=edge_sum("records_in_per_event", hashed),
                   hash_bytes=hash_local + hash_remote if None not in (hash_local, hash_remote) else None,
                   reflected=s["correctness"]["reflected"], raw_files=len(m["raw_sha256"]))
    for stage, name in (("apply", "ingest_to_apply"), ("visibility", "window_to_visibility")):
        summary.update({stage + "_" + k: x for k, x in s["latency_ms"][name].items()})
    final_metrics = {node["name"]: node["metrics"] for node in read_json(raw / "final-job.json")["vertices"]}
    for source, target, _, _ in control["edges"]:
        upstream, downstream = final_metrics[source], final_metrics[target]
        if (not upstream["write-records-complete"] or not downstream["read-records-complete"]
                or upstream["write-records"] != downstream["read-records"]):
            raise ValueError(f"Incomplete terminal edge counts at {info}: {source} -> {target}")
    summary["flushed_partials_total"] = final_metrics["global-merge"]["read-records"] if merge else None
    summary["final_rows"] = s["correctness"]["output_rows"]
    summary["checkpointed_kib"] = avg((c["checkpointed_size"]/1024 for c in ck), median)
    output = rows(raw / "expected.csv")
    # The epoch is wall-clock aligned separately in every run. Normalize it before comparing tapes.
    from hashlib import sha256
    digest = sha256()
    for r in output:
        digest.update(f"{r['key']},{int(r['start_ms'])-phases['epoch']},{r['count']},{r['sum']},{r['check']}\n".encode())
    summary["normalized_oracle_sha256"] = digest.hexdigest()
    salt = [info | r for r in event_counts(raw) if v == "C" and "subtask" in r]
    return summary, tasks, edges, salt


def report(regenerate):
    plan = read_json(CAMPAIGN / "plan.json")
    out = CAMPAIGN / "derived"
    out.mkdir(exist_ok=True)
    records, tasks, edges, salts, fixtures = [], [], [], [], []
    for v, ref in plan["fixtures"].items():
        path = LOCK_ROOT / "fixture" / ref["run_id"] / "manifest.json"
        m = read_json(path)
        if sha(path) != ref["manifest_sha256"] or raw_checksums(path.parent / "raw") != m["raw_sha256"]:
            raise ValueError("Fixture raw/manifest hash mismatch")
        fixtures.append(dict(variant=v, run_id=m["run_id"], **read_json(path.parent / "raw/correctness.json")))
    skipped = []
    for trial in plan["order"]:
        paths = attempts(trial)
        live = []
        for path in paths:
            m = read_json(path)
            if (path.parent / "start").exists():
                live.append(path)
            else:
                if raw_checksums(path.parent / "raw") != m["raw_sha256"]:
                    raise ValueError("Unpublished evidence changed")
                skipped.append(dict(variant=trial["variant"], seed=trial["seed"], run_id=m["run_id"],
                                    status=m["benchmark_state"], reasons=m["reasons"]))
        if not live:
            continue
        if len(live) != 1:
            raise ValueError("Multiple publications in a cell")
        row, task, edge, salt = describe(trial, plan, live[0], regenerate)
        records.append(row)
        tasks.extend(task)
        edges.extend(edge)
        salts.extend(salt)
    pairs = []
    for a, b in combinations(records, 2):
        if a["seed"] == b["seed"]:
            difference = max(a["actual"], b["actual"]) / min(a["actual"], b["actual"]) - 1
            pairs.append(dict(seed=a["seed"], a=a["variant"], b=b["variant"], a_run=a["run_id"], b_run=b["run_id"],
                              relative_actual=difference, matched=difference <= .02 and
                              a["normalized_oracle_sha256"] == b["normalized_oracle_sha256"]))
    good = len(records) == 12 and len(pairs) == 18 and all(r["matched"] for r in pairs)
    cells = []
    for v in VARIANTS:
        group = [r for r in records if r["variant"] == v]
        cell = dict(cell=v, display=v, n=len(group))
        for panels in PLOTS.values():
            for key, _ in panels:
                for suffix, f in (("", median), ("_min", min), ("_max", max)):
                    cell[key + suffix] = avg((r[key] for r in group), f)
        cell["stable_count"] = sum(r["stable"] for r in group)
        fraction = cell["stable_count"] / len(group) if group else None
        for field in ("stable", "stable_min", "stable_max"):
            cell[field] = fraction
        cells.append(cell)
    for name, data in [("runs", records), ("subtasks", tasks), ("edges", edges), ("hot-salts", salts),
                       ("fixtures", fixtures), ("pairs", pairs), ("cells", cells), ("unpublished", skipped)]:
        write_csv(out / (name + ".csv"), data)
    for name, panels in PLOTS.items():
        caption = "WSL2 · TM quota 2 · hot 80% · 4,700 events/s target · 300 s · median and seed range"
        if name == "throughput":
            caption += " · stability = stable / valid"
        bars(out / (name + ".svg"), cells, [(k, cap, 1 if k == "stable" else None) for k, cap in panels],
             "E4 · " + name, subtitle=caption)
    stage_rows = []
    for task in tasks:
        stage = task["vertex"]
        if stage in (RAW_STAGE[task["variant"]], "global-merge"):
            kind = "merge" if stage == "global-merge" else "raw"
            stage_rows.append(dict(task, cell=task["variant"], entity=f"{kind} {task['subtask']}"))
    heatmap(out / "subtasks.svg", stage_rows, VARIANTS, ["raw 0", "raw 1", "raw 2", "raw 3", "merge 0", "merge 1"],
            [("input_eps", "Input records/s", 4700), ("busy_ms_s", "Busy ms/s", 1000),
             ("bp_ms_s", "Backpressure ms/s", 1000), ("active_key_windows", "Open buckets", 1024)],
            "E4 · Subtask distribution", "Medians of per-run means or boundary rates. N/A includes absent subtasks.",
            cell_label=lambda v: v + " · " + RAW_STAGE[v])
    mandatory = ["applied", "visible", "cpu", "input_cv", "busy_max", "checkpoint", "checkpoint_ms", "memory",
                 "local", "remote", "hash_records", "hash_bytes", "active", "apply_p99", "visibility_p99"]
    good &= all(all(r[k] is not None for k in mandatory) and
                (r["variant"] in "AB" or r["partials"] is not None) for r in records)
    gate = "PASS" if good else "PARTIAL"
    lines = [f"# E4 · {gate}", "", "각 값은 300초 정상 구간 run에서 구한 뒤 seed 간 중앙값을 취했다. "
             "그래프 수염은 최솟값과 최댓값이다. 안정 비율은 안정 run 수를 전체 유효 run 수로 나눴다.", "",
             "|군|유효|안정 비율|ACK/s|적용/s|적용 p99 ms|가시성 p99 ms|CPU-s/백만 건|HASH B/원본|",
             "|---|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for c in cells:
        lines.append("| " + " | ".join([c["cell"], str(c["n"])] + [fmt(c[k]) for k in
                     ("stable", "actual", "applied", "apply_p99", "visibility_p99", "cpu", "hash_bytes")]) + " |")
    unstable = [r for r in records if not r["stable"]]
    if unstable:
        lines.extend(["", "### 유효 불안정 실행", ""])
        for r in unstable:
            lines.append(f"- {r['variant']} · seed {r['seed']} · {', '.join(r['reasons'])}. "
                         f"[{r['run_id']} 원본 로그](../../confirmation/{r['run_id']}/raw/compose.log)")
    lines.extend(["", " ".join(f"[{name}]({name}.svg)" for name in PLOTS),
                  "", "[정확성](fixtures.csv) · [seed 짝 비교](pairs.csv) · [실행별 결과](runs.csv) · "
                  "[실제 hot salt→subtask](hot-salts.csv) · [subtask 분포](subtasks.csv) · [edge별 비용](edges.csv)",
                  "", "CPU는 TM cgroup 실사용량이다. 메모리는 TM 전체 cgroup 사용량이고 활성 창은 단계별 열린 버킷의 합이다. "
                  "full checkpoint 크기에는 source/sink 등도 포함된다. 직접 상태 메모리, incremental checkpoint, "
                  "flush·merge의 단독 CPU는 N/A다. 단일 TM에서 HASH와 FORWARD 모두 local bytes를 사용할 수 있다. "
                  "partial flush 수는 merge 입력 레코드로 측정하며 예외 원본 수는 종료 계수에서 점검한다.",
                  "", "## 근거 실행", ""])
    if good:
        lines[-2:] = ["", "## 같은 seed에서 A 대비 관측 차이", "",
                      "아래 값은 seed별 차이를 구한 후 취한 중앙값이다. 음수는 해당 비용 감소를 뜻한다.", "",
                      "|군|최대 raw Busy 차이 (ms/s)|적용 p99 차이 (ms)|가시성 p99 차이 (ms)|"
                      "CPU 차이 (s/백만 건)|full checkpoint 차이 (KiB)|HASH 차이 (B/건)|",
                      "|---|---:|---:|---:|---:|---:|---:|"]
        baseline = {r["seed"]: r for r in records if r["variant"] == "A"}
        for v in "BCD":
            group = [r for r in records if r["variant"] == v]
            changes = [median(r[k] - baseline[r["seed"]][k] for r in group) for k in
                       ("busy_max", "apply_p99", "visibility_p99", "cpu", "checkpoint", "hash_bytes")]
            lines.append("| " + v + " | " + " | ".join(fmt(x) for x in changes) + " |")
        a, b, c, d = cells
        routes = []
        for salt in range(4):
            owners = sorted({r["subtask"] for r in salts if int(r[f"hot_salt{salt}"]) > 0})
            routes.append(f"salt {salt}→subtask {','.join(owners)}")
        lines.extend(["",
                      f"원본 처리 subtask의 최대 평균 Busy는 A {fmt(a['busy_max'])}, B {fmt(b['busy_max'])}, "
                      f"C {fmt(c['busy_max'])}, D {fmt(d['busy_max'])} ms/s였다. C의 key 0 배치는 "
                      f"{', '.join(routes)}였다. C/D는 초당 {fmt(c['partials'])}/{fmt(d['partials'])}개 "
                      f"부분 결과를 병합했다. Full checkpoint 중앙값은 A {fmt(a['checkpoint'])}, "
                      f"C {fmt(c['checkpoint'])}, D {fmt(d['checkpoint'])} KiB였다.",
                      "", f"D의 HASH 전송량은 {fmt(d['hash_bytes'])} B/원본이었다. 전체 edge local bytes는 "
                      f"A {fmt(a['local'])}, D {fmt(d['local'])} B/원본으로 측정됐다. "
                      f"측정한 TM CPU 비용은 네 군이 {fmt(min(x['cpu'] for x in cells))}–"
                      f"{fmt(max(x['cpu'] for x in cells))} CPU-s/백만 원본 범위였다.",
                      "", "네 군 모두 같은 목표 입력률에서 측정했다. variant별 최대 지속 capacity는 N/A다. "
                      "D의 첫 FORWARD edge와 C의 첫 HASH edge는 단일 TM 안에서 모두 직렬화·전송된다. "
                      "전체 local bytes와 HASH만 집계한 bytes를 함께 보고한다. [subtask별 분포](subtasks.svg)",
                      "", "## 근거 실행", ""])
    for r in fixtures + records + skipped:
        phase = "fixture" if "source" in r else "confirmation"
        lines.append(f"- {r['variant']} · [{r['run_id']}](../../{phase}/{r['run_id']}/manifest.json)")
    (out / "report.md").write_text("\n".join(lines) + "\n")
    print(f"E4 {gate}: {len(fixtures)} fixtures, {len(records)}/12 long runs, {len(pairs)}/18 pairs")
    return good


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--regenerate", action="store_true")
    raise SystemExit(not report(parser.parse_args().regenerate))
