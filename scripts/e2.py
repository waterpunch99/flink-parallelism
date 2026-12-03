"""Run the E2 TaskManager CPU quota and operator parallelism comparisons."""

import argparse
import fcntl
import json
import subprocess
import sys
import time

from e1 import (SEEDS, STABLE, UNSTABLE, journal_results, manifest_dir, published, read_json,
                resource_start_failed, shuffled, wait_for_resources)
from run import LOCK_ROOT, ROOT, code_hash, save, sha

CAMPAIGN = LOCK_ROOT / "e2"
CELLS = {
    "baseline": (2, 1, 1, 1),
    "targeted": (2, 1, 2, 1),
    "cpu": (4, 1, 1, 1),
    "both": (4, 1, 2, 1),
    "all": (2, 2, 2, 2),
}
COMMON, HIGH = 3700, 4700
PHASES = {"exploration": (300, 30, 90, 5), "confirmation": (600, 90, 300, 10)}
E1_CELLS = {"baseline": HIGH, "all": 4200}
PROTOCOL = ROOT / "docs/CPU-PARALLELISM-PROTOCOL.md"


def condition(cell, rate, seed, phase):
    cpu, source, keyed, sink = CELLS[cell]
    return dict(cell=cell, rate=rate, seed=seed, phase=phase, cpu=cpu, source_p=source, keyed_p=keyed, sink_p=sink)


def order():
    long = [(cell, COMMON) for cell in CELLS] + [(cell, HIGH) for cell in ("targeted", "cpu")]
    return {"exploration": [condition("targeted", HIGH, 41, "exploration")],
            "confirmation": [condition(cell, rate, seed, "confirmation")
                             for seed in SEEDS for cell, rate in shuffled(long, seed)]}


def execution_hashes():
    return {name: value for name, value in code_hash().items()
            if name not in ("scripts/e1.py", "scripts/e1_report.py") and not name.startswith("scripts/e2")}


def plan():
    e1_plan = read_json(LOCK_ROOT / "e1/exploration-plan.json")
    jar = sha(ROOT / "target/benchmark.jar")
    hashes = execution_hashes()
    if (jar, hashes["scripts/run.py"], hashes["scripts/analyze.py"]) != (
            e1_plan["jar_sha256"], e1_plan["runner_sha256"], e1_plan["analysis_sha256"]):
        raise RuntimeError("JAR or common measurement code differs from E1")
    e1_results = journal_results(LOCK_ROOT / "e1", "confirmation")
    references = {}
    for cell, rate in E1_CELLS.items():
        p = CELLS[cell][2]
        trials = [run for run in e1_results if (run["p"], run["rate"], run["status"]) == (p, rate, STABLE)]
        if sorted(trial["seed"] for trial in trials) != list(SEEDS):
            raise RuntimeError(f"Missing E1 confirmation references for {cell}")
        references[cell] = [dict(run_id=run["run_id"], seed=run["seed"], phase=run["phase"],
                                 manifest_sha256=sha(manifest_dir(run) / "manifest.json")) for run in trials]
    return dict(order=order(), e1_cells=references, protocol_sha256=sha(PROTOCOL), jar_sha256=jar,
                execution_sha256=hashes, launcher_sha256=sha(ROOT / "scripts/e2.py"),
                timeout_sum_s=sum(PHASES[phase][0] * len(trials) for phase, trials in order().items()))


def label(run):
    return f"e2-{run['cell']}-r{run['rate']}-s{run['seed']}"


def run_stage(phase, allocation, resume):
    timeout, warm, measure, tail = PHASES[phase]
    trials = allocation["order"][phase]
    journal = CAMPAIGN / f"{phase}.jsonl"
    recorded = journal_results(CAMPAIGN, phase) if resume else []
    completed = {(r["cell"], r["rate"], r["seed"]) for r in recorded if published(r)}
    for run in recorded:
        if not published(run) and not resource_start_failed(run["reasons"]):
            raise RuntimeError(f"Review startup failure at {manifest_dir(run)} before resuming")
    with journal.open("a" if resume else "x", buffering=1) as log:
        for trial in trials:
            if (trial["cell"], trial["rate"], trial["seed"]) in completed:
                continue
            wait_for_resources(log)
            argv = [sys.executable, "scripts/run.py", "--experiment", "E2", "--phase", phase, "--scenario", label(trial)]
            args = {key: trial[key] for key in ("cpu", "source_p", "keyed_p", "sink_p", "rate", "seed")}
            for key, value in dict(args, warm=warm, measure=measure, tail=tail).items():
                argv.extend(("--" + key.replace("_", "-"), str(value)))
            earlier = set((LOCK_ROOT / phase).glob("*/manifest.json"))
            print(json.dumps(dict(event="launch", condition=trial, argv=argv)), file=log)
            started = time.monotonic()
            process = subprocess.Popen(argv, cwd=ROOT)
            try:
                code = process.wait(timeout=timeout)
            except (subprocess.TimeoutExpired, KeyboardInterrupt):
                process.terminate()
                code = process.wait(timeout=25)
            candidates = [read_json(path) for path in set((LOCK_ROOT / phase).glob("*/manifest.json")) - earlier]
            manifests = [manifest for manifest in candidates if manifest["config"]["scenario"] == label(trial)]
            if len(manifests) != 1:
                raise RuntimeError(f"Expected one sealed manifest for {label(trial)}, runner exit {code}")
            manifest = manifests[0]
            result = dict(trial, event="result", run_id=manifest["run_id"], status=manifest["benchmark_state"],
                          exit_code=code, reasons=manifest["reasons"], elapsed_s=round(time.monotonic() - started, 2))
            print(json.dumps(result), file=log)
            print(json.dumps(result), flush=True)
            if (manifest["cleanup"] or not published(result) or result["elapsed_s"] > timeout
                    or result["status"] not in (STABLE, UNSTABLE)):
                raise RuntimeError(f"Review failed run before continuing: {manifest_dir(result)}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=[*PHASES, "campaign"])
    parser.add_argument("--resume", action="store_true")
    args = parser.parse_args()
    LOCK_ROOT.mkdir(exist_ok=True)
    with (LOCK_ROOT / ".e2.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = CAMPAIGN / "plan.json"
        current = plan()
        if args.phase in ("exploration", "campaign") and not args.resume:
            CAMPAIGN.mkdir()
            save(path, current)
        if read_json(path) != current:
            raise RuntimeError("Execution inputs differ from the sealed E2 allocation")
        if args.phase in ("exploration", "campaign"):
            run_stage("exploration", current, args.resume)
        if args.phase in ("confirmation", "campaign"):
            from e2_controls import audit
            checks = [audit(CAMPAIGN, run, current) for run in journal_results(CAMPAIGN, "exploration")
                      if published(run)]
            if len(checks) != 1 or checks[0]["errors"]:
                raise RuntimeError(f"E2 exploration control verification failed: {checks}")
            run_stage("confirmation", current, args.resume)


if __name__ == "__main__":
    main()
