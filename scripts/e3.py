"""Run the bounded E3 matrix with an immutable allocation and append-only journals."""

import argparse
from collections import Counter
import fcntl
import json
import subprocess
import sys
import time

from e1 import SEEDS, journal_results, manifest_dir, published, read_json, resource_start_failed, shuffled, wait_for_resources
from e2_controls import WORKLOAD
from run import LOCK_ROOT, ROOT, code_hash, save, sha

CAMPAIGN = LOCK_ROOT / "e3"
PROTOCOL = ROOT / "docs/HOT-KEY-PROTOCOL.md"
RATE = 4700
CELLS = ((0, 2), (0, 4), (500000, 2), (800000, 2), (800000, 4))
PHASES = {"exploration": (300, 30, 90, 5), "confirmation": (600, 90, 300, 10)}


def condition(hot, keyed, seed, phase):
    cell = f"h{hot // 10000}-p{keyed}"
    return dict(cell=cell, rate=RATE, seed=seed, phase=phase, cpu=2, source_p=4,
                keyed_p=keyed, sink_p=1, hot=hot)


def label(run):
    return f"e3-{run['cell']}-r{run['rate']}-s{run['seed']}"


def allocation():
    history = read_json(LOCK_ROOT / "e2/plan.json")
    order = {"exploration": [condition(500000, 4, 41, "exploration")],
             "confirmation": [condition(hot, keyed, seed, "confirmation")
                              for seed in SEEDS for hot, keyed in shuffled(CELLS, seed)]}
    if "## E2 · CPU와 Operator Parallelism · PASS" not in (ROOT / "docs/STATUS.md").read_text():
        raise RuntimeError("E3 requires verified E2 results")
    execution = {name: digest for name, digest in code_hash().items()
                 if name in ("pom.xml", "compose.yaml", "scripts/run.py", "scripts/analyze.py",
                             "scripts/environment.py", "scripts/e1.py", "scripts/e2_controls.py",
                             "scripts/e3.py", "scripts/e3_controls.py") or name.startswith("src/main/")}
    return dict(order=order, e1_cells=history["e1_cells"], protocol_sha256=sha(PROTOCOL),
                e2_plan_sha256=sha(LOCK_ROOT / "e2/plan.json"), execution_sha256=execution,
                jar_sha256=sha(ROOT / "target/benchmark.jar"),
                timeout_sum_s=sum(PHASES[phase][0] * len(items) for phase, items in order.items()))


def benchmark(trial, argv):
    timeout = PHASES[trial["phase"]][0]
    earlier = set((LOCK_ROOT / trial["phase"]).glob("*/manifest.json"))
    started = time.monotonic()
    process = subprocess.Popen(argv, cwd=ROOT)
    try:
        exit_code = process.wait(timeout=timeout)
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        process.terminate()
        exit_code = process.wait(timeout=25)
    manifests = [read_json(path) for path in set((LOCK_ROOT / trial["phase"]).glob("*/manifest.json")) - earlier]
    matches = [item for item in manifests if item["config"]["scenario"] == label(trial)]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one manifest for {label(trial)}, runner exit {exit_code}")
    manifest = matches[0]
    return dict(trial, event="result", run_id=manifest["run_id"], status=manifest["benchmark_state"],
                reasons=manifest["reasons"], exit_code=exit_code,
                elapsed_s=round(time.monotonic() - started, 2))


def run_stage(phase, plan):
    from e3_controls import audit_run

    _, warm, measure, tail = PHASES[phase]
    journal = CAMPAIGN / f"{phase}.jsonl"
    completed = Counter()
    for run in journal_results(CAMPAIGN, phase):
        if published(run):
            audit_run(run, plan)
            completed[label(run)] += 1
        elif not resource_start_failed(run["reasons"]):
            raise RuntimeError(f"Review unpublished failure at {manifest_dir(run)}")
    if any(count > 1 for count in completed.values()):
        raise RuntimeError("Duplicate E3 publications")
    with journal.open("a", buffering=1) as log:
        for trial in plan["order"][phase]:
            if label(trial) in completed:
                continue
            wait_for_resources(log)
            argv = [sys.executable, "scripts/run.py", "--experiment", "E3", "--phase", phase,
                    "--scenario", label(trial), "--key-audit"]
            opts = WORKLOAD | {key: trial[key] for key in ("cpu", "source_p", "keyed_p", "sink_p",
                                                           "rate", "seed", "hot")}
            for key, value in dict(opts, warm=warm, measure=measure, tail=tail).items():
                argv.extend(("--" + key.replace("_", "-"), str(value)))
            print(json.dumps(dict(event="launch", condition=trial, argv=argv)), file=log)
            result = benchmark(trial, argv)
            print(json.dumps(result), file=log)
            print(json.dumps(result), flush=True)
            audit_run(result, plan)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=[*PHASES, "campaign"])
    opts = parser.parse_args()
    with (LOCK_ROOT / ".e3.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = CAMPAIGN / "plan.json"
        current = allocation()
        if not path.exists() and opts.phase in ("exploration", "campaign"):
            CAMPAIGN.mkdir()
            save(path, current)
        if read_json(path) != current:
            raise RuntimeError("Execution inputs differ from the sealed E3 allocation")
        if opts.phase in ("exploration", "campaign"):
            run_stage("exploration", current)
        if opts.phase in ("confirmation", "campaign"):
            from e3_controls import audit_run
            short = [run for run in journal_results(CAMPAIGN, "exploration") if published(run)]
            if len(short) != 1:
                raise RuntimeError("E3 confirmation requires the E3 exploration run")
            audit_run(short[0], current)
            run_stage("confirmation", current)


if __name__ == "__main__":
    main()
