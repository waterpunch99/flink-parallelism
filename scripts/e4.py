"""Compare four aggregation graphs at the same input rate after fixture validation."""
import fcntl
import json
import subprocess
import sys

from analyze import analyze, rows
from e1 import SEEDS, read_json, shuffled, wait_for_resources
from e2_controls import WORKLOAD, audit, raw_checksums
from e4_fixture import VARIANTS, event_counts, topology
from run import LOCK_ROOT, ROOT, code_hash, save, sha

CAMPAIGN = LOCK_ROOT / "e4"


def allocation():
    prior = read_json(LOCK_ROOT / "e3/derived/evidence.json")
    handoff = prior["handoff"]
    if (prior["gate"] != "PASS" or handoff["state"] != "READY" or handoff["cpu"] != 2
            or handoff["hot_ppm"] != 800000 or handoff["keyed_p"] != [2, 4]
            or handoff["source_p"] != 4 or handoff["sink_p"] != 1 or len(handoff["actual"]) != 6
            or handoff["workload"]["target_events_per_s"] != 4700):
        raise ValueError("E3 results do not match the E4 reference conditions")
    jar = sha(ROOT / "target/benchmark.jar")
    fixtures = {}
    for path in sorted((LOCK_ROOT / "fixture").glob("*/manifest.json")):
        m = read_json(path)
        if m["benchmark_state"] == "FIXTURE_PASS" and m["jar_sha256"] == jar and not m["cleanup"]:
            if m["raw_sha256"] != raw_checksums(path.parent / "raw"):
                raise ValueError(f"Fixture evidence changed at {path}")
            fixtures[m["config"]["variant"]] = dict(run_id=m["run_id"], manifest_sha256=sha(path))
    if set(fixtures) != set(VARIANTS):
        raise ValueError(f"Required passing fixtures for this JAR: {fixtures.keys()}")
    order = [dict(variant=v, seed=seed, keyed_p=2 if v == "A" else 4, phase="confirmation",
                  cpu=2, source_p=4, sink_p=1, rate=4700) for seed in SEEDS for v in shuffled(VARIANTS, seed)]
    execution = {p: h for p, h in code_hash().items() if p.startswith("src/main/") or p in {
        "compose.yaml", "pom.xml", "scripts/run.py", "scripts/analyze.py", "scripts/environment.py",
        "scripts/e4_fixture.py", "scripts/e4.py", "scripts/e2_controls.py", "scripts/e1.py"}}
    return dict(jar_sha256=jar, execution_sha256=execution, fixtures=fixtures, order=order,
                protocol_sha256=sha(ROOT / "docs/AGGREGATION-PROTOCOL.md"), handoff=handoff,
                e1_cells=read_json(LOCK_ROOT / "e3/plan.json")["e1_cells"])


def label(trial):
    return f"e4-{trial['variant']}-s{trial['seed']}"


def audit_trial(trial, plan, path, *, regenerate=False):
    m = read_json(path)
    v = trial["variant"]
    run = trial | dict(run_id=m["run_id"], status=m["benchmark_state"], reasons=m["reasons"],
                       exit_code=int(not m["benchmark_state"].startswith("VALID")), elapsed_s=m["elapsed_s"])
    if run["exit_code"]:
        raise ValueError(f"Review attempt {m['run_id']}: {m['reasons']}")
    original = read_json(CAMPAIGN / "plan.json")
    if all(m["source_sha256"].get(p) == h for p, h in original["execution_sha256"].items()):
        plan = original
    else:
        plan = revised_plan(original)
    fixture = LOCK_ROOT / "fixture" / plan["fixtures"]["A"]["run_id"] / "manifest.json"
    vm_memory = read_json(fixture)["preflight"]["engine"]["MemTotal"]
    control = audit(CAMPAIGN, run, plan, vm_memory=vm_memory, experiment="E4", scenario=label(trial),
                    workload=WORKLOAD | dict(hot=800000, variant=v, key_audit=False), graph=topology(v))
    if control["errors"]:
        raise ValueError(control["errors"])
    raw = path.parent / "raw"
    summary = analyze(path.parent, m) if regenerate else read_json(path.parent / "derived/summary.json")
    counts = event_counts(raw)
    if (not summary["correctness"]["pass_"] or sum(int(r["applied"]) for r in counts) != m["count"]
            or sum(int(r["late"]) for r in counts) != 0):
        raise ValueError(f"Post-drain E4 count mismatch: {m['run_id']}")
    if v in "CD" and any(int(r["applied"]) for r in counts if "subtask" not in r):
        raise ValueError("Unexpected deferred raw work during bounded-jitter performance input")
    if v == "C":
        hot = sum(int(r["count"]) for r in rows(raw / "expected.csv") if int(r["key"]) == 0)
        salt_counts = [sum(int(r[f"hot_salt{i}"]) for r in counts if "subtask" in r) for i in range(4)]
        if sum(salt_counts) != hot or min(salt_counts) <= 0:
            raise ValueError("Hot salt counts differ from oracle")
    return control


def attempts(trial):
    return [p for p in sorted((LOCK_ROOT / "confirmation").glob("*/manifest.json"))
            if read_json(p)["config"].get("scenario") == label(trial)]


def revised_plan(original):
    revision = CAMPAIGN / "host-audit.json"
    if not revision.exists():
        return original
    amendment = read_json(revision)
    hashes = amendment["audit_sha256"]
    if set(hashes) != {"scripts/e2_controls.py", "scripts/e4.py"} or amendment["original_plan"] != sha(CAMPAIGN / "plan.json"):
        raise ValueError("Unexpected E4 audit revision")
    return original | {"execution_sha256": original["execution_sha256"] | hashes}


def campaign():
    plan = allocation()
    CAMPAIGN.mkdir(exist_ok=True)
    path = CAMPAIGN / "plan.json"
    if not path.exists():
        save(path, plan)
    if revised_plan(read_json(path)) != plan:
        raise ValueError("E4 execution inputs differ from the sealed plan")
    with (CAMPAIGN / "campaign.jsonl").open("a", buffering=1) as log:
        for trial in plan["order"]:
            existing = [p for p in attempts(trial) if (p.parent / "start").exists()]
            if existing:
                if len(existing) != 1:
                    raise ValueError("Duplicate published condition")
                audit_trial(trial, plan, existing[0])
                continue
            wait_for_resources(log)
            manifests = [read_json(p) for phase in ("smoke", "pilot", "exploration", "confirmation")
                         for p in (LOCK_ROOT / phase).glob("*/manifest.json")]
            if sum("phases_ms" in m for m in manifests) >= 85 or sum(m["elapsed_s"] for m in manifests) + 600 > 50400:
                raise RuntimeError("Benchmark run count or runtime limit reached")
            args = WORKLOAD | trial | dict(hot=800000, experiment="E4", scenario=label(trial),
                                          warm=90, measure=300, tail=10)
            argv = [sys.executable, "scripts/run.py"]
            for key, value in args.items():
                argv.extend(["--" + key.replace("_", "-"), str(value)])
            print(json.dumps(dict(event="launch", argv=argv)), file=log)
            process = subprocess.Popen(argv, cwd=ROOT)
            try:
                result = process.wait(timeout=600)
            except (KeyboardInterrupt, subprocess.TimeoutExpired):
                process.terminate()
                process.wait(timeout=25)
                raise
            last = attempts(trial)[-1]
            print(json.dumps(dict(event="result", run_id=last.parent.name, exit_code=result)), file=log)
            if result:
                raise RuntimeError(f"Review runner failure: {last}")
            audit_trial(trial, plan, last)


if __name__ == "__main__":
    with (LOCK_ROOT / ".e4.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        campaign()
