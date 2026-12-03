"""Run the E1 capacity trials at fixed TaskManager CPU quota."""

import argparse
import csv
import fcntl
import json
from random import Random
from statistics import mean
import subprocess
import sys
import time

import environment
from run import LOCK_ROOT, RESOURCE_START_FAILURE, ROOT, save, sha

PARALLELISMS = (1, 2, 4, 8)
SEEDS = (41, 42, 43)
STABLE = "VALID_STABLE"
UNSTABLE = "VALID_UNSTABLE"
ALLOCATED_SECONDS = 8 * 300 + 15 * 600
STAGES = {"exploration": (8, 300, 30, 90, 5), "confirmation": (15, 600, 90, 300, 10)}


def shuffled(items, seed):
    result = list(items)
    Random(seed).shuffle(result)
    return result


def vertex_stats(directory, duration):
    with (directory / "derived/series.csv").open() as source:
        fresh = {row["t_s"] for row in csv.DictReader(source) if row["clock_fresh"] == "True"}
    with (directory / "derived/subtasks.csv").open() as source:
        tasks = {}
        for row in csv.DictReader(source):
            if row["t_s"] in fresh and 0 <= float(row["t_s"]) < duration:
                key = row["vertex"], int(row["subtask"])
                tasks.setdefault(key, []).append(row)
    vertices = {}
    for (vertex, task), samples in sorted(tasks.items()):
        values = {field: [float(row[field]) for row in samples if row[field]]
                  for field in ("busy_ms_s", "idle_ms_s", "bp_ms_s")}
        vertices.setdefault(vertex, {})[task] = {
            "samples": {field: len(data) for field, data in values.items()},
            **{field: mean(data) if data else None for field, data in values.items()},
        }
    return vertices


def vertex_max(vertices, name, metric):
    values = [task[metric] for task in vertices.get(name, {}).values()]
    return max(values) if values and all(value is not None for value in values) else None


def keyed_near_limit(vertices):
    busy = vertex_max(vertices, "keyed-window", "busy_ms_s")
    downstream = [vertex_max(vertices, name, "bp_ms_s") for name in
                  ("keyed-window", "kafka-sink: Writer", "kafka-sink: Committer")]
    return busy is not None and busy >= 800 and None not in downstream and max(downstream) < 100


def keyed_pattern(vertices):
    upstream = [vertex_max(vertices, name, "bp_ms_s") for name in ("Source: kafka-source", "parse")]
    return keyed_near_limit(vertices) and None not in upstream and max(upstream) >= 100


def read_json(path):
    return json.loads(path.read_text())


def manifest_dir(run):
    return LOCK_ROOT / run["phase"] / run["run_id"]


def journal_results(campaign, stage):
    journal = campaign / f"{stage}.jsonl"
    events = [json.loads(line) for line in journal.read_text().splitlines()] if journal.exists() else []
    results = [event for event in events if event["event"] == "result"]
    if sum(event["event"] == "launch" for event in events) != len(results):
        raise RuntimeError(f"Unsealed launch in {journal}")
    return results


def published(run):
    return (manifest_dir(run) / "start").exists()


def report_reasons(reasons):
    if reasons == ["Abort: M0 start thresholds for VM, Windows memory or disk failed"]:
        return [f"Abort: {RESOURCE_START_FAILURE}"]
    return reasons


def resource_start_failed(reasons):
    return report_reasons(reasons) == [f"Abort: {RESOURCE_START_FAILURE}"]


def wait_for_resources(log):
    deadline = time.monotonic() + 360
    while time.monotonic() < deadline:
        vm = environment.vm(ROOT)
        windows = environment.windows()
        vm_available = vm["memory"]["MemAvailable"]
        available = windows["available"]
        disk = min(vm["disk_free"], windows["disk_free"])
        ready = (vm_available >= 7.75 * environment.GIB and available >= 4 * environment.GIB
                 and disk >= 30 * environment.GIB)
        print(json.dumps(dict(event="readiness", ready=ready, vm_available_b=vm_available,
                              windows_available_b=available, min_disk_free_b=disk,
                              wall_ms=time.time_ns() // 1_000_000)), file=log)
        if ready:
            return
        time.sleep(10)
    raise RuntimeError("Startup resource thresholds were not met within 360 s")


def run_stage(campaign, stage, conditions, resume):
    slots, timeout, warm, measure, tail = STAGES[stage]
    journal = campaign / f"{stage}.jsonl"
    completed = {}
    if resume:
        for run in journal_results(campaign, stage):
            if published(run):
                completed[(run["p"], run["rate"], run["seed"])] = run
            elif not resource_start_failed(run["reasons"]):
                raise RuntimeError(f"Review the non-resource startup failure at {manifest_dir(run)} before resuming")
    with journal.open("a" if resume else "x", buffering=1) as log:
        for index, condition in enumerate(conditions):
            if index >= slots:
                raise ValueError(f"{stage} exceeds the allocated number of runs")
            condition = dict(condition, phase=stage)
            p, rate, seed = (condition[key] for key in ("p", "rate", "seed"))
            if (p, rate, seed) in completed:
                yield completed[(p, rate, seed)]
                continue
            wait_for_resources(log)
            label = f"e1-{campaign.name}-p{p}-r{rate}-s{seed}"
            argv = [sys.executable, "scripts/run.py", "--experiment", "E1", "--phase", stage,
                    "--scenario", label, "--source-p", str(p), "--keyed-p", str(p), "--sink-p", str(p),
                    "--rate", str(rate), "--seed", str(seed), "--warm", str(warm),
                    "--measure", str(measure), "--tail", str(tail)]
            earlier = set((LOCK_ROOT / stage).glob("*/manifest.json"))
            print(json.dumps(dict(event="launch", condition=condition, argv=argv)), file=log)
            started = time.monotonic()
            process = subprocess.Popen(argv, cwd=ROOT)
            try:
                code = process.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                process.terminate()
                code = process.wait(timeout=25)
            manifests = [read_json(path) for path in set((LOCK_ROOT / stage).glob("*/manifest.json")) - earlier]
            manifests = [manifest for manifest in manifests if manifest["config"]["scenario"] == label]
            if len(manifests) != 1:
                raise RuntimeError(f"Expected one sealed manifest for {label}, runner exit {code}")
            manifest = manifests[0]
            completed = dict(condition, event="result", run_id=manifest["run_id"], exit_code=code,
                             status=manifest["benchmark_state"], reasons=manifest["reasons"],
                             elapsed_s=round(time.monotonic() - started, 2))
            print(json.dumps(completed), file=log)
            print(json.dumps(completed), flush=True)
            directory = manifest_dir(completed)
            if manifest["cleanup"] or not (directory / "start").exists() or any(
                    reason.startswith(("Abort: 15 s of", "Abort: Detected OOM", "Abort: Disk safety"))
                    for reason in manifest["reasons"]):
                raise RuntimeError(f"Inspect prepublication, resource or cleanup failure at {directory}")
            if time.monotonic() - started > timeout:
                raise RuntimeError(f"{stage} time limit exceeded at {directory}")
            yield completed


def explore(campaign, resume):
    protocol = ROOT / "docs/CAPACITY-PROTOCOL.md"
    if resume:
        check_inputs(campaign)
    else:
        save(campaign / "exploration-plan.json", dict(
            protocol_sha256=sha(protocol), runner_sha256=sha(ROOT / "scripts/run.py"),
            analysis_sha256=sha(ROOT / "scripts/analyze.py"), jar_sha256=sha(ROOT / "target/benchmark.jar"),
            short_runs=8, long_runs=15, timeout_sum_seconds=ALLOCATED_SECONDS,
            first_order=shuffled(PARALLELISMS, 41), second_order=shuffled(PARALLELISMS, 42)))

    def conditions():
        for p in shuffled(PARALLELISMS, 41):
            yield dict(p=p, rate=2100, seed=41, role="initial")
        for p in shuffled(PARALLELISMS, 42):
            yield dict(p=p, rate=4200 if initial[p] == STABLE else 1050, seed=41, role="second")

    initial = {}
    for run in run_stage(campaign, "exploration", conditions(), resume):
        if run["role"] == "initial":
            initial[run["p"]] = run["status"]


def confirmation_plan(exploration):
    points = {(run["p"], run["rate"]): run for run in exploration}
    stable = {p: max((rate for (parallelism, rate), run in points.items()
                      if p == parallelism and run["status"] == STABLE), default=None)
              for p in PARALLELISMS}
    cells = [dict(p=p, rate=rate, role="stable_candidate") for p, rate in stable.items() if rate]
    diagnostics = {}
    for (p, rate), run in points.items():
        if run["status"] not in (STABLE, UNSTABLE):
            continue
        directory = manifest_dir(run)
        vertices = vertex_stats(directory, 90)
        diagnostics[run["run_id"]] = dict(vertices=vertices, keyed_pattern=keyed_pattern(vertices))
    candidate = None
    for p, next_p in zip(PARALLELISMS, PARALLELISMS[1:]):
        if not stable[p] or not stable[next_p]:
            continue
        for rate in (2100, 4200):
            lower, higher = points.get((p, rate)), points.get((next_p, rate))
            if (rate > stable[p] and lower and lower["status"] == UNSTABLE and higher
                    and higher["status"] == STABLE and diagnostics[lower["run_id"]]["keyed_pattern"]):
                candidate = dict(p0=p, p1=next_p, rate=rate, run_ids=[lower["run_id"], higher["run_id"]],
                                 basis="different stability at the same explored rate with keyed saturation pattern")
                break
        if candidate:
            break
    if candidate is None:
        for p, next_p in zip(PARALLELISMS, PARALLELISMS[1:]):
            if stable[p] == stable[next_p] == 4200:
                run = points[(p, 4200)]
                if keyed_near_limit(diagnostics[run["run_id"]]["vertices"]):
                    candidate = dict(p0=p, p1=next_p, rate=4700, run_ids=[run["run_id"]],
                                     basis="stable 4200 with high keyed Busy and low downstream BP; 4700 upper probe")
                    break
    if candidate:
        cells.append(dict(p=candidate["p0"], rate=candidate["rate"], role="upper_candidate"))
    order = [dict(cell, seed=seed) for seed in SEEDS for cell in shuffled(cells, seed)]
    return dict(cells=cells, candidate=candidate, diagnostics=diagnostics, order=order)


def check_inputs(campaign):
    plan = read_json(campaign / "exploration-plan.json")
    for name, file in (("protocol", "docs/CAPACITY-PROTOCOL.md"), ("runner", "scripts/run.py"),
                       ("analysis", "scripts/analyze.py"), ("jar", "target/benchmark.jar")):
        if plan[f"{name}_sha256"] != sha(ROOT / file):
            raise RuntimeError(f"E1 comparison inputs changed since exploration: {file}")


def confirm(campaign, resume):
    check_inputs(campaign)
    completed = [run for run in journal_results(campaign, "exploration") if published(run)]
    if len(completed) != 8:
        raise RuntimeError("Exploration allocation is incomplete")
    path = campaign / "confirmation-plan.json"
    if resume:
        plan = read_json(path)
    else:
        plan = confirmation_plan(completed)
        save(path, plan)
    print("E1 confirmation order", plan["order"], flush=True)
    for _ in run_stage(campaign, "confirmation", plan["order"], resume):
        pass


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=STAGES)
    parser.add_argument("--resume", action="store_true", help="Continue unfinished trials from the existing journal")
    parser.add_argument("--wait-for-exploration", action="store_true", help="Wait for the running exploration before confirming")
    args = parser.parse_args()
    if args.wait_for_exploration and args.stage != "confirmation":
        parser.error("--wait-for-exploration requires confirmation")
    LOCK_ROOT.mkdir(exist_ok=True)
    campaign = LOCK_ROOT / "e1"
    with (LOCK_ROOT / ".e1.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX if args.wait_for_exploration else fcntl.LOCK_EX | fcntl.LOCK_NB)
        if args.stage == "exploration":
            if not args.resume:
                campaign.mkdir()
            explore(campaign, args.resume)
        else:
            confirm(campaign, args.resume)


if __name__ == "__main__":
    main()
