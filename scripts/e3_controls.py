"""Cross-check E3 producer ACKs, source splits and actual Flink key routing."""

from collections import Counter
import re

from analyze import rows
from e1 import STABLE, UNSTABLE, manifest_dir, published, read_json
from e2_controls import WORKLOAD, audit, load_samples
from e3 import CAMPAIGN, label

PARTITIONS = 8
MAX_P = 128
PARTITION_OFFSET = re.compile(r"-in\.partition\.([0-7])\.currentOffset$")


def int_rows(path):
    return [{key: int(value) for key, value in row.items()} for row in rows(path)]


def output_keys(path):
    counts = Counter()
    for row in rows(path):
        counts[int(row["key"])] += int(row["count"])
    return counts


def histograms(raw, keys, parallelism, count):
    ack_rows = int_rows(raw / "key-acks.csv")
    cells = {(row["partition"], row["key"]) for row in ack_rows}
    if len(ack_rows) != len(cells) or cells != {(p, k) for p in range(PARTITIONS) for k in range(keys)}:
        raise ValueError("Producer histogram does not cover each partition/key pair exactly once")
    if any(not 0 <= row["measure_acks"] <= row["all_acks"] for row in ack_rows):
        raise ValueError("Invalid producer ACK histogram counts")
    by_key, by_partition = Counter(), Counter()
    for row in ack_rows:
        by_key[row["key"]] += row["all_acks"]
        by_partition[row["partition"]] += row["all_acks"]
    terminals = int_rows(raw / "terminal-offsets.csv")
    if len(terminals) != PARTITIONS or {row["partition"] for row in terminals} != set(range(PARTITIONS)) or any(
            any(row[field] != by_partition[row["partition"]] for field in ("input_leo", "input_ack", "planned_stop"))
            or row["planned_stop"] != (count + PARTITIONS - 1 - row["partition"]) // PARTITIONS
            for row in terminals):
        raise ValueError("Producer histogram disagrees with Kafka offsets or independent partition routing")
    driver, = int_rows(raw / "driver-final.csv")
    if sum(by_partition.values()) != count or sum(row["measure_acks"] for row in ack_rows) != driver["ack_measure"]:
        raise ValueError("Producer histogram disagrees with driver phase totals")

    mapped = {}
    paths = set(raw.glob("key-inputs-*.csv"))
    if paths != {raw / f"key-inputs-{i}.csv" for i in range(parallelism)}:
        raise ValueError("Missing or extra keyed subtask histograms")
    for task in range(parallelism):
        for row in int_rows(raw / f"key-inputs-{task}.csv"):
            key, group, records = (row[field] for field in ("key", "key_group", "records_in"))
            if (key in mapped or not 0 <= key < keys or not 0 <= group < MAX_P or records <= 0
                    or row["observed_subtask"] != task or row["expected_subtask"] != task
                    or group * parallelism // MAX_P != task):
                raise ValueError(f"Inconsistent Flink key-group/runtime subtask for key {key}")
            mapped[key] = row
    received = Counter({key: row["records_in"] for key, row in mapped.items()})
    if received != by_key or received != output_keys(raw / "expected.csv") or received != output_keys(raw / "output.csv"):
        raise ValueError("Per-key ACK, keyed input, reference and output counts differ")
    return ack_rows, mapped


def source_assignments(samples, phases, source_p):
    owners = {partition: set() for partition in range(PARTITIONS)}
    lower, upper = phases["warm_until"], phases["measure_until"]
    for sample in samples:
        if not lower <= sample["wall_ms"] < upper:
            continue
        for endpoint, scope in sample.items():
            if "/subtasks/" not in endpoint or scope.get("vertex") != "Source: kafka-source":
                continue
            for name in scope.get("values", {}):
                if match := PARTITION_OFFSET.search(name):
                    owners[int(match[1])].add(scope["subtask"])
    if any(len(tasks) != 1 for tasks in owners.values()):
        raise ValueError(f"Unobserved or reassigned Kafka source splits: {owners}")
    mapping = {partition: next(iter(tasks)) for partition, tasks in owners.items()}
    if Counter(mapping.values()) != {task: PARTITIONS // source_p for task in range(source_p)}:
        raise ValueError(f"Unexpected split ownership: {mapping}")
    return mapping


def audit_run(run, plan):
    directory = manifest_dir(run)
    if not published(run) or run["status"] not in (STABLE, UNSTABLE):
        raise RuntimeError(f"Review invalid E3 attempt: {directory} {run['reasons']}")
    if not any(all(run[key] == value for key, value in trial.items()) for trial in plan["order"][run["phase"]]):
        raise RuntimeError(f"Unallocated E3 condition: {directory}")
    control = audit(CAMPAIGN, run, plan, experiment="E3", scenario=label(run),
                    workload=WORKLOAD | dict(hot=run["hot"], key_audit=True))
    if control["errors"]:
        raise RuntimeError(f"E3 control audit failure: {directory} {control['errors']}")
    raw = directory / "raw"
    manifest = read_json(directory / "manifest.json")
    ack, mapping = histograms(raw, manifest["config"]["keys"], run["keyed_p"], manifest["count"])
    splits = source_assignments(load_samples(raw), manifest["phases_ms"], run["source_p"])
    total = sum(row["measure_acks"] for row in ack)
    if not total or 0 not in mapping:
        raise ValueError(f"Missing normal ACKs or key 0: {directory}")
    actual_share = sum(row["measure_acks"] for row in ack if row["key"] == 0) / total
    expected_share = (run["hot"] / 1_000_000) if run["hot"] else 1 / manifest["config"]["keys"]
    if abs(actual_share - expected_share) > .005:
        raise ValueError(f"Measured key 0 share {actual_share:.4%} differs from E3 distribution: {directory}")
    return dict(control=control, ack=ack, mapping=mapping, splits=splits)
