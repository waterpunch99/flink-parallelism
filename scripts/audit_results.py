"""Audit sealed experiment evidence and rebuild results in a new directory."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from xml.etree import ElementTree

from analyze import analyze, rows, write_csv
from e1 import read_json, report_reasons
from e2_controls import expected_graph, graph_controls, raw_checksums
from e4_fixture import event_counts, oracle, topology
from run import ARCHIVED_EXPERIMENTS, PREFLIGHT_EXPERIMENT, ROOT, VERIFICATION_EXPERIMENT, sha

PHASES = ("smoke", "pilot", "exploration", "confirmation", "fixture")
REPORTS = ("e1", "e2", "e3", "e4")
PROTOCOLS = {
    "e1": ("CAPACITY-PROTOCOL.md", "M2-PROTOCOL.md"),
    "e2": ("CPU-PARALLELISM-PROTOCOL.md", "M3-PROTOCOL.md"),
    "e3": ("HOT-KEY-PROTOCOL.md", "M4-PROTOCOL.md"),
    "e4": ("AGGREGATION-PROTOCOL.md", "M5-PROTOCOL.md"),
}
VALID = ("VALID_STABLE", "VALID_UNSTABLE")


def require(condition, detail):
    if not condition:
        raise ValueError(detail)


def link(src, dst):
    dst.symlink_to(os.path.relpath(src, dst.parent), target_is_directory=src.is_dir())


def stage(source, destination, verification):
    destination.mkdir(parents=True)
    for experiment in REPORTS:
        campaign = destination / experiment
        campaign.mkdir()
        for path in sorted((source / experiment).glob("*")):
            if path.suffix in (".json", ".jsonl"):
                link(path, campaign / path.name)
    manifests = {}
    for archive in (source, *verification):
        for phase in PHASES:
            stage_phase(archive, destination, phase, manifests)
    return manifests


def stage_phase(source, destination, phase, manifests):
    for path in sorted((source / phase).glob("*/manifest.json")):
        manifest = read_json(path)
        run_id = manifest["run_id"]
        require((phase, run_id) == (manifest["config"]["phase"], path.parent.name)
                and run_id not in manifests, f"{path}: manifest path")
        require(raw_checksums(path.parent / "raw") == manifest["raw_sha256"], f"{path}: raw SHA-256")
        target = destination / phase / run_id
        target.mkdir(parents=True)
        for name in ("manifest.json", "raw", "start"):
            original = path.parent / name
            if original.exists():
                link(original, target / name)
        manifests[run_id] = (target, manifest)


def audit_plans(runs, manifests, known):
    seen = set()
    for experiment, (protocol, archived_protocol) in PROTOCOLS.items():
        campaign = runs / experiment
        plan_name = "exploration-plan.json" if experiment == "e1" else "plan.json"
        plan = read_json(campaign / plan_name)
        expected_hash = plan["protocol_sha256"]
        require(sha(ROOT / "docs" / protocol) == expected_hash
                or any(expected_hash in known[f"docs/{name}"] for name in (protocol, archived_protocol)),
                f"{experiment}: protocol hash")
        if experiment == "e3":
            require(sha(runs / "e2/plan.json") == plan.get("e2_plan_sha256", plan.get("m3_plan_sha256")),
                    "E3: E2 plan hash")
        order = (read_json(campaign / "confirmation-plan.json")["order"] if experiment == "e1"
                 else plan["order"])
        journals = [("confirmation", campaign / "campaign.jsonl")] if experiment == "e4" else [
            (phase, campaign / f"{phase}.jsonl") for phase in ("exploration", "confirmation")]
        for phase, journal in journals:
            pending = None
            published = []
            verdicts = {}
            for line in journal.read_text().splitlines():
                entry = json.loads(line)
                if entry["event"] == "launch":
                    require(pending is None, f"{journal}: unsealed launch")
                    pending = entry
                elif entry["event"] == "result":
                    run_id = entry["run_id"]
                    directory, manifest = manifests[run_id]
                    require(run_id not in seen and directory.parent.name == phase
                            and manifest["config"]["experiment"].lower() == experiment
                            and pending is not None and pending["argv"][1:] == manifest["command"],
                            f"{journal}: command or run mismatch for {run_id}")
                    require(entry["exit_code"] == int(manifest["benchmark_state"] not in VALID or bool(manifest["cleanup"])),
                            f"{journal}: exit code for {run_id}")
                    if "status" in entry:
                        require((entry["status"], entry["reasons"]) ==
                                (manifest["benchmark_state"], manifest["reasons"])
                                and entry["elapsed_s"] >= manifest["elapsed_s"],
                                f"{journal}: result mismatch for {run_id}")
                    if (directory / "start").exists():
                        condition = pending.get("condition", manifest["config"])
                        published.append(condition)
                        verdicts[(condition.get("p"), condition["rate"])] = manifest["benchmark_state"]
                    seen.add(run_id)
                    pending = None
            require(pending is None, f"{journal}: unfinished launch")
            if experiment == "e1":
                if phase == "exploration":
                    first, second = [published[index:index + 4] for index in (0, 4)]
                    require([r["p"] for r in first] == plan["first_order"]
                            and [r["p"] for r in second] == plan["second_order"]
                            and all(r["rate"] == 2100 and r["seed"] == 41 for r in first)
                            and all(r["rate"] == (4200 if verdicts.get((r["p"], 2100)) == VALID[0] else 1050)
                                    for r in second), "E1: exploration allocation")
                    continue
                expected = order
            else:
                expected = order if experiment == "e4" else order[phase]
            require(len(expected) == len(published) and all(
                all(trial.get(key) == value for key, value in planned.items())
                for planned, trial in zip(expected, published)), f"{journal}: published order")
    expected = {run_id for run_id, (_, m) in manifests.items()
                if m["config"]["experiment"].lower() in REPORTS and m["config"]["phase"] != "fixture"}
    require(seen == expected, "Campaign journal does not cover all E1–E4 attempts")


def audit_fixture(raw, config):
    data = [(r["stage"], *(int(r[k]) for k in ("id", "key", "timestamp", "value"))) for r in rows(raw / "input.csv")]
    expected = oracle(data, config["rounds"])
    cumulative = 0
    for stage in ("idle", "straggler", "resume", "finish"):
        acks = rows(raw / (stage + "-acks.csv"))
        require([(int(r["id"]), int(r["partition"]), int(r["offset"])) for r in acks] ==
                [(event, event % 8, event // 8) for name, event, *_ in data if name == stage],
                f"{raw}: fixture ACKs for {stage}")
        cumulative += len(acks)
        if stage != "finish":
            meters = read_json(raw / (stage + "-progress.json"))[-1]["meters"]
            closers = [wm for name, _, wm, _, _ in meters if name in ("global-merge", "keyed-window")]
            require(set(closers) == {10999 if stage == "resume" else 4000}
                    and sum((applied or 0) + (deferred or 0) for _, _, _, applied, deferred in meters) == cumulative,
                    f"{raw}: fixture watermark or accepted count at {stage}")
    columns = ("key", "start", "end", "count", "sum", "check")
    target = sorted((*key, *value) for key, value in expected.items())
    for name in ("expected", "output"):
        table = rows(raw / (name + ".csv"))
        require(sorted(tuple(int(r[k]) for k in columns) for r in table) == target, f"{raw}: fixture {name}")
        if name == "output":
            require(all(int(r["partition"]) == int(r["key"]) % 8 for r in table), f"{raw}: fixture output routing")
    fixture = read_json(raw / "correctness.json")
    counts = event_counts(raw)
    require(all(not fixture[k] for k in ("duplicate", "extra", "missing", "mismatch"))
            and (fixture["source"], fixture["applied"], fixture["late"]) == (len(data), 300, 7)
            and sum(int(r["applied"]) for r in counts) == fixture["applied"]
            and sum(int(r["late"]) for r in counts) == fixture["late"],
            f"{raw}: fixture correctness")
    return fixture


def provenance(paths):
    def git(*args, check=True):
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, check=check)

    revisions = git("log", "--format=%H", "HEAD").stdout.decode().splitlines()
    known = defaultdict(lambda: defaultdict(list))
    for revision in revisions:
        listed = set(git("ls-tree", "-r", "--name-only", revision).stdout.decode().splitlines())
        for path in sorted(paths & listed):
            digest = hashlib.sha256(git("show", f"{revision}:{path}").stdout).hexdigest()
            known[path][digest].append(revision)
    return revisions, known


def audit_run(directory, manifest, known, revisions):
    raw = directory / "raw"
    config = manifest["config"]
    experiment = ARCHIVED_EXPERIMENTS.get(config["experiment"], config["experiment"])
    run_id = manifest["run_id"]
    phase = manifest.get("phases_ms", {})
    published = (directory / "start").is_file()
    if published:
        start, warm, measure, tail = (phase[key] for key in ("start", "warm_until", "measure_until", "tail_until"))
        require([warm - start, measure - warm, tail - measure] ==
                [config[key] * 1000 for key in ("warm", "measure", "tail")]
                and int((directory / "start").read_text()) == start
                and manifest["started_ms"] <= start < tail
                and (manifest["benchmark_state"] not in VALID or tail <= manifest["ended_ms"])
                and phase["epoch"] == start // 5000 * 5000
                and manifest["count"] == config["rate"] * (config["warm"] + config["measure"] + config["tail"]),
                f"{run_id}: phase/producer schedule")
    if "compose_sha256" in manifest:
        require(sha(raw / "compose.yaml") == manifest["compose_sha256"], f"{run_id}: rendered Compose hash")
    vertices, edges = graph_controls(read_json(raw / "job.json")) if (raw / "job.json").exists() else ([], set())
    tm = manifest.get("containers", {}).get("tm", {})
    if tm:
        require(tm["nano_cpus"] == config["cpu"] * 10**9, f"{run_id}: deployed TM quota")
    if "code_commit" in manifest:
        require(manifest["code_commit"] in revisions, f"{run_id}: missing recorded Git commit")
    status = manifest["benchmark_state"]
    path = directory / "derived/summary.json"
    if experiment in (PREFLIGHT_EXPERIMENT, VERIFICATION_EXPERIMENT) and published and all(
            (raw / name).is_file() for name in ("driver-final.csv", "kafka.csv", "samples.jsonl")):
        analyze(directory, manifest)
    fixture = audit_fixture(raw, config) if status == "FIXTURE_PASS" else None
    summary = read_json(path) if path.exists() else {}
    samples_file = raw / "samples.jsonl"
    snapshots = [json.loads(line) for line in samples_file.read_text().splitlines()] if samples_file.exists() else []
    startup_file = raw / "startup-resources.json"
    startup = read_json(startup_file) if startup_file.exists() else {}
    sampled_quota = sorted({sample["tm"]["cpu.max"].rstrip(";")
                            for sample in (startup, *snapshots) if "cpu.max" in sample.get("tm", {})})
    if status in (*VALID, "FIXTURE_PASS") and config["mode"] != "producer":
        variant = config.get("variant")
        planned_vertices, planned_edges = topology(variant) if variant else expected_graph(config)
        if config["mode"] == "relay":
            require([(name, p) for name, p, _ in vertices] ==
                    [(name.replace("keyed-window", "relay"), p) for name, p, _ in planned_vertices]
                    and all(strategy == "FORWARD" for _, _, strategy, _ in edges), f"{run_id}: relay graph")
        else:
            require((vertices, edges) == (planned_vertices, planned_edges), f"{run_id}: physical graph")
        job_config = read_json(raw / "job-config.json")["execution-config"]
        require(job_config["restart-strategy"] == "Restart deactivated.", f"{run_id}: restart config")
    if status in VALID:
        require((summary["status"], summary["reasons"]) == (status, manifest["reasons"])
                and summary["correctness"]["pass_"] and not manifest["cleanup"], f"{run_id}: regenerated verdict")
        require(sampled_quota == [f"{config['cpu'] * 100000} 100000"], f"{run_id}: sampled TM quota")
        offsets = rows(raw / "terminal-offsets.csv")
        require([int(row["partition"]) for row in offsets] == list(range(8))
                and all(row["input_leo"] == row["input_ack"] == row["planned_stop"] for row in offsets)
                and sum(int(row["input_leo"]) for row in offsets) == manifest["count"]
                and sum(int(row["output_leo"]) for row in offsets) == summary["correctness"].get("output_rows", 0),
                f"{run_id}: ACK/LEO/stop or output mismatch")
        if config["mode"] != "producer":
            exceptions = read_json(raw / "final-exceptions.json")
            require(read_json(raw / "final-job.json")["state"] == "FINISHED"
                    and not exceptions["all-exceptions"]
                    and not exceptions.get("exceptionHistory", {}).get("entries")
                    and all(s.get("job", {}).get("state") not in {"RESTARTING", "FAILING", "FAILED", "CANCELED"}
                            for s in snapshots), f"{run_id}: final or observed job state")
    missing = [field for field, value in summary.get("rates_per_second", {}).items() if value is None]
    if summary:
        missing += [field for field, trend in summary["trends"].items() if trend["slope"] is None]
        missing += [field for field, dist in summary["latency_ms"].items() if not dist["n"]]
    unavailable_sources = [path for path, digest in manifest.get("source_sha256", {}).items() if digest not in known[path]]
    return dict(run_id=run_id, **(config | {"experiment": experiment}), published=published,
                sealed_status=status, reasons=report_reasons(manifest.get("reasons")),
                regenerated_status=summary.get("status"), correctness=summary.get("correctness", {}).get("pass_")
                if not fixture else True, actual_input_eps=summary.get("actual_input_eps"),
                observed_output_rows=summary.get("correctness", {}).get("output_rows") if not fixture else fixture["rows"],
                collected_samples=len(snapshots), sampled_tm_cpu_max=sampled_quota,
                checkpoints=summary.get("checkpoints_completed_during_measure"), failed_checkpoints=summary.get("checkpoints_failed"),
                missing_common_metrics=missing, raw_files=len(manifest["raw_sha256"]), vertices=vertices, edges=sorted(edges),
                jar_sha256=manifest.get("jar_sha256"), compose_sha256=manifest.get("compose_sha256"),
                manifest_sha256=sha(directory / "manifest.json"),
                git_commit=manifest.get("code_commit"), source_hashes_absent_from_git=unavailable_sources,
                manifest=str((directory / "manifest.json").relative_to(directory.parents[1])),
                summary=str(path.relative_to(directory.parents[1])) if summary else None,
                runtime_s=manifest["elapsed_s"], **{f"{key}_ms": value for key, value in phase.items()})


def check_outputs(source, destination):
    changes = []
    charts = 0
    for svg in sorted(destination.glob("**/derived/*.svg")):
        root = ElementTree.parse(svg).getroot()
        require(root.tag == "{http://www.w3.org/2000/svg}svg" and root.get("viewBox"), f"{svg}: invalid SVG")
        charts += 1
    for experiment in REPORTS:
        derived = destination / experiment / "derived"
        report = derived / "report.md"
        for link_target in re.findall(r"\]\(([^)]+)\)", report.read_text()):
            require((derived / link_target.split("#", 1)[0]).exists(), f"{report}: broken link {link_target}")
    for file in sorted(destination.glob("**/derived/*")):
        if file.is_file():
            path = file.relative_to(destination)
            prior = source / path
            changes.append(dict(path=str(path), previous_sha256=sha(prior) if prior.is_file() else None,
                                regenerated_sha256=sha(file)))
    return changes, charts


def representative(manifests):
    pairs = [(directory, m) for directory, m in manifests.values()
             if ARCHIVED_EXPERIMENTS.get(m["config"]["experiment"], m["config"]["experiment"]) == VERIFICATION_EXPERIMENT
             and m["config"]["scenario"] == "representative-e4-D-s41" and m["benchmark_state"] in VALID]
    if not pairs:
        return None
    require(len(pairs) == 1, "Expected one valid E4 representative run")
    reference = next((directory, m) for directory, m in manifests.values()
                     if m["config"]["experiment"] == "E4" and m["config"]["scenario"] == "e4-D-s41"
                     and m["benchmark_state"] in VALID)
    reproduced = pairs[0]
    old, new = (m for _, m in (reference, reproduced))
    old_config, new_config = ({key: value for key, value in m["config"].items()
                               if key not in ("experiment", "scenario")} for m in (old, new))
    require(old_config == new_config, "Representative workload/config does not match E4")
    exec_paths = ("compose.yaml", "pom.xml", "scripts/run.py", "scripts/analyze.py", "scripts/environment.py")
    require(all(new["source_sha256"].get(path) == digest for path, digest in old["source_sha256"].items()
                if path in exec_paths or path.startswith("src/main/")), "Representative execution sources differ")
    measurements = []
    output_data = []
    for directory, manifest in (reference, reproduced):
        summary = read_json(directory / "derived/summary.json")
        actual = summary["actual_input_eps"]
        rates = summary["rates_per_second"]
        measurements.append(dict(run_id=manifest["run_id"], jar_sha256=manifest["jar_sha256"],
                                 status=summary["status"], actual_input_eps=actual, applied_eps=rates["applied"],
                                 tm_used_cores=rates["tm_usage_usec"] / 1e6, latency_ms=summary["latency_ms"],
                                 checkpoints=summary["checkpoints_completed_during_measure"],
                                 failures=summary["checkpoints_failed"], correctness=summary["correctness"]))
        epoch = manifest["phases_ms"]["epoch"]
        output_data.append(sorted((int(r["key"]), int(r["start_ms"]) - epoch, int(r["end_ms"]) - epoch,
                                   *(int(r[key]) for key in ("count", "sum", "check")))
                                  for r in rows(directory / "raw/output.csv")))
    a, b = (run["actual_input_eps"] for run in measurements)
    relative = abs(a - b) / min(a, b)
    require(output_data[0] == output_data[1] and relative <= .02, "Representative output or actual input mismatch")
    return dict(reference=measurements[0], reproduced=measurements[1], actual_relative_delta=relative,
                normalized_output_equal=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "runs")
    parser.add_argument("--verification", type=Path, action="append", default=[],
                        help="optional archive with additional verification runs")
    parser.add_argument("--output", type=Path, required=True, help="new output directory")
    args = parser.parse_args()
    source, output = args.source.resolve(), args.output.resolve()
    require(not output.exists(), f"Use a new output directory: {output}")
    runs = output / "runs"
    manifests = stage(source, runs, [path.resolve() for path in args.verification])
    source_paths = {path for _, m in manifests.values() for path in m.get("source_sha256", {})}
    protocol_paths = {f"docs/{name}" for names in PROTOCOLS.values() for name in names}
    revisions, known = provenance(source_paths | protocol_paths)
    audit_plans(runs, manifests, known)
    for name in ("scripts", "docs"):
        shutil.copytree(ROOT / name, output / name, ignore=shutil.ignore_patterns("__pycache__"))
    for experiment in REPORTS:
        command = [sys.executable, f"scripts/{experiment}_report.py"]
        if experiment in ("e3", "e4"):
            command.append("--regenerate")
        subprocess.run(command, cwd=output, check=True)
    records = [audit_run(directory, manifest, known, revisions) for directory, manifest in manifests.values()]
    repeated = representative(manifests)
    if repeated:
        (output / "representative.json").write_text(json.dumps(repeated, indent=2) + "\n")
    changes, charts = check_outputs(source, runs)
    write_csv(output / "run-audit.csv", records)
    write_csv(output / "derived-hashes.csv", changes)
    stages = {name: dict(Counter(r["sealed_status"] for r in records if r["experiment"] == name))
              for name in sorted({r["experiment"] for r in records})}
    evidence = dict(stages=stages, raw_files=sum(r["raw_files"] for r in records), run_count=len(records),
                    published_count=sum(r["published"] for r in records), svg_count=charts,
                    changed_campaign_files=sum(r["previous_sha256"] != r["regenerated_sha256"] for r in changes
                                               if r["path"].split("/")[0] in REPORTS),
                    derived_files=len(changes),
                    analysis_sha256=sha(ROOT / "scripts/analyze.py"),
                    report_sha256={experiment: sha(ROOT / f"scripts/{experiment}_report.py") for experiment in REPORTS},
                    regenerated_verdict_differences=[r["run_id"] for r in records if r["regenerated_status"]
                                                     and r["regenerated_status"] != r["sealed_status"]])
    (output / "audit.json").write_text(json.dumps(evidence, indent=2) + "\n")
    print(json.dumps(evidence))


if __name__ == "__main__":
    main()
