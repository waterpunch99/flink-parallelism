"""Audit the raw E2 controls and E1 reference equivalence."""

import json

from e1 import STABLE, UNSTABLE, manifest_dir, read_json
from e1_report import LIMITS, VERTICES
from e2 import PHASES, label
from run import sha

WORKLOAD = dict(mode="aggregate", keys=1024, hot=0, payload=128, rounds=65536, latency_sample=1024)
JVM_ARGS = ("-XX:ActiveProcessorCount=2", "-XX:+UseG1GC", "-XX:ParallelGCThreads=2", "-XX:ConcGCThreads=1")
IMAGE_IDS = {
    "jm": "sha256:a1e5082748388267468d8febe52b22c50f13231d7796be98a6d040cd151dccfd",
    "kafka": "sha256:5862db4a63a6dd7d46fd14771b10a1b39e069c2c47f17d8e4640f960720a0ead",
}
IMAGE_IDS.update(tm=IMAGE_IDS["jm"], client=IMAGE_IDS["jm"])


def raw_checksums(raw):
    return {path.name: sha(path) for path in raw.iterdir() if path.is_file()}


def load_samples(raw):
    path = raw / "samples.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def graph_controls(job):
    names = {vertex["id"]: vertex["name"] for vertex in job["vertices"]}
    vertices = [(v["name"], v["parallelism"], v["maxParallelism"]) for v in job["vertices"]]
    edges = {(names[parent["id"]], names[node["id"]], parent["ship_strategy"], parent["exchange"])
             for node in job["plan"]["nodes"] for parent in node.get("inputs", [])}
    return vertices, edges


def expected_graph(run):
    source, keyed, sink = (run[key] for key in ("source_p", "keyed_p", "sink_p"))
    vertices = [(v, p, 128) for v, p in zip(VERTICES, (source, source, keyed, sink, sink))]
    strategies = ("FORWARD", "HASH", "REBALANCE" if keyed != sink else "FORWARD", "FORWARD")
    edges = {(before, after, strategy, "pipelined_bounded")
             for before, after, strategy in zip(VERTICES, VERTICES[1:], strategies)}
    return vertices, edges


def audit(campaign, run, allocation, *, experiment="E2", scenario=None, workload=WORKLOAD, graph=None, vm_memory=10429939712):
    directory = manifest_dir(run)
    raw = directory / "raw"
    manifest_path = directory / "manifest.json"
    manifest = read_json(manifest_path)
    errors = []
    if raw_checksums(raw) != manifest["raw_sha256"]:
        raise RuntimeError(f"Raw SHA-256 mismatch at {directory}")
    if run.get("manifest_sha256") and sha(manifest_path) != run["manifest_sha256"]:
        raise RuntimeError(f"Sealed E1 reference changed at {directory}")
    if manifest["jar_sha256"] != allocation["jar_sha256"] or any(
            manifest["source_sha256"].get(path) != digest for path, digest in allocation["execution_sha256"].items()):
        errors.append("execution source or JAR SHA-256")

    config = manifest["config"]
    timeout, warm, measure, tail = PHASES[run["phase"]]
    reference = run.get("source") == "E1"
    expected = dict(workload, experiment="E1" if reference else experiment, warm=warm, measure=measure, tail=tail,
                    **{key: run[key] for key in ("phase", "cpu", "source_p", "keyed_p", "sink_p", "rate", "seed")})
    if not reference:
        expected["scenario"] = scenario or label(run)
    errors.extend(f"config {key}" for key, value in expected.items() if config.get(key) != value)
    if (manifest["run_id"], manifest["benchmark_state"], manifest["reasons"]) != (
            run["run_id"], run["status"], run["reasons"]):
        errors.append("manifest/journal disagreement")
    if not (directory / "start").exists():
        return dict(errors=errors + ["no publication"], raw_files=len(manifest["raw_sha256"]))

    if manifest["cleanup"] or (run["status"] in (STABLE, UNSTABLE) and run["exit_code"]):
        errors.append("runner exit or cleanup")
    if manifest["elapsed_s"] > timeout or run["elapsed_s"] > timeout:
        errors.append("run exceeded configured timeout")
    phase = manifest["phases_ms"]
    bounds = [phase[key] for key in ("start", "warm_until", "measure_until", "tail_until")]
    if [b - a for a, b in zip(bounds, bounds[1:])] != [1000 * sec for sec in (warm, measure, tail)]:
        errors.append("phase boundaries")
    if manifest["count"] != run["rate"] * (warm + measure + tail) or manifest["sample_interval_seconds"] != 5:
        errors.append("event count or sampling interval")
    env = manifest["preflight"]["engine"]
    if (env["ServerVersion"], env["Architecture"], env["CgroupVersion"], env["NCPU"], env["MemTotal"]) != (
            "29.4.0", "x86_64", "2", 12, vm_memory):
        errors.append("execution host")
    startup = read_json(raw / "startup-resources.json")
    samples = load_samples(raw)
    effective = {}
    for role, (quota, mib) in LIMITS.items():
        if role == "tm":
            quota = run["cpu"] * 100000
        memory = mib * 1024 ** 2
        values = {field: {sample[role][field].rstrip(";") for sample in (startup, *samples)
                          if field in sample.get(role, {})}
                  for field in ("cpu.max", "memory.max", "cpuset.cpus.effective")}
        if list(values.values()) != [{f"{quota} 100000"}, {str(memory)}, {"0-11"}]:
            errors.append(f"{role} effective quota, memory or cpuset")
        effective[role] = {field: sorted(observed) for field, observed in values.items()}
        container = manifest["containers"][role]
        if (container["nano_cpus"], container["memory"], container["memory_swap"], container["image_id"]) != (
                quota * 10000, memory, memory, IMAGE_IDS[role]):
            errors.append(f"{role} requested quota, memory, swap or image")

    job = read_json(raw / "job.json")
    vertices, edges = graph_controls(job)
    if (vertices, edges) != (graph if graph is not None else expected_graph(run)):
        errors.append("vertex parallelism, chaining, maxP or edge")
    reference = allocation["e1_cells"]["baseline"][0]
    reference_job = read_json(campaign.parent / reference["phase"] / reference["run_id"] / "raw/job.json")
    if graph is None and {v["name"]: v["id"] for v in job["vertices"]} != {v["name"]: v["id"] for v in reference_job["vertices"]}:
        errors.append("physical vertex IDs differ from E1")
    slots = max(p for _, p, _ in vertices)
    tms = read_json(raw / "taskmanagers.json")
    placement = read_json(raw / "placement.json")
    tm = tms[0] if len(tms) == 1 else {}
    resource = tm.get("totalResource", {})
    if (tm.get("slotsNumber"), tm.get("freeSlots"), resource.get("cpuCores"),
            tm.get("hardware", {}).get("cpuCores")) != (8, 8 - slots, 8.0, 2):
        errors.append("TM count, JVM processor count or slot use")
    if {v["id"]: len(v["subtasks"]) for v in placement} != {v["id"]: v["parallelism"] for v in job["vertices"]} or any(
            task["taskmanager-id"] != tm.get("id") or task["attempt"] != 0
            for vertex in placement for task in vertex["subtasks"]):
        errors.append("subtask placement or initial attempt")
    compose_log = (raw / "compose.log").read_text()
    if any(flag not in compose_log for flag in JVM_ARGS):
        errors.append("JVM process flags")
    chk = read_json(raw / "checkpoint-config.json")
    if tuple(chk[key] for key in ("interval", "timeout", "state_backend", "mode",
                                  "max_concurrent", "unaligned_checkpoints")) != (
            30000, 60000, "HashMapStateBackend", "exactly_once", 1, False):
        errors.append("checkpoint config")
    if (raw / "initial-offsets.txt").read_text().splitlines() != [
            f"{name} latest=[0, 0, 0, 0, 0, 0, 0, 0]" for name in ("-in", "-out")]:
        errors.append("fresh offsets or partition count")
    if run["status"] in (STABLE, UNSTABLE):
        if read_json(raw / "final-job.json")["state"] != "FINISHED" or read_json(
                raw / "final-exceptions.json")["all-exceptions"]:
            errors.append("terminal job state or exceptions")
    return dict(errors=errors, raw_files=len(manifest["raw_sha256"]), effective=effective,
                vertices=vertices, edges=sorted(edges), total_slots=tm.get("slotsNumber"), occupied_slots=slots,
                scheduler_cores=resource.get("cpuCores"), jvm_processors=tm.get("hardware", {}).get("cpuCores"))
