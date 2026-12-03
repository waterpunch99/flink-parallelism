import csv
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from e1 import SEEDS, STABLE, UNSTABLE
from e2_controls import expected_graph
from e3 import CELLS, condition
from e3_controls import histograms, source_assignments
from e3_report import METRICS, comparisons, handoff, imbalance


class TestE3(unittest.TestCase):
    def test_only_keyed_parallelism_changes_physical_graph(self):
        a = expected_graph(condition(800000, 2, 41, "confirmation"))
        b = expected_graph(condition(800000, 4, 41, "confirmation"))
        self.assertEqual(a[1], b[1])
        self.assertEqual([row[1] for row in a[0]], [4, 4, 2, 1, 1])
        self.assertEqual([row[1] for row in b[0]], [4, 4, 4, 1, 1])
        self.assertEqual(len(CELLS) * len(SEEDS), 15)

    def test_histogram_rejects_wrong_actual_subtask(self):
        with TemporaryDirectory() as temporary:
            raw = Path(temporary)
            self.csv(raw / "key-acks.csv", ("partition", "key", "all_acks", "measure_acks"),
                     [(p, k, int(k == p % 2), int(k == p % 2)) for p in range(8) for k in range(2)])
            self.csv(raw / "terminal-offsets.csv", ("partition", "input_leo", "input_ack", "planned_stop"),
                     [(p, 1, 1, 1) for p in range(8)])
            self.csv(raw / "driver-final.csv", ("ack_measure",), [(8,)])
            fields = ("key", "key_group", "expected_subtask", "observed_subtask", "records_in")
            self.csv(raw / "key-inputs-0.csv", fields, [(0, 10, 0, 0, 4)])
            self.csv(raw / "key-inputs-1.csv", fields, [(1, 70, 1, 1, 4)])
            for name in ("expected.csv", "output.csv"):
                self.csv(raw / name, ("key", "count"), [(0, 4), (1, 4)])
            ack, mapping = histograms(raw, 2, 2, 8)
            self.assertEqual(sum(row["measure_acks"] for row in ack), 8)
            self.assertEqual(mapping[1]["observed_subtask"], 1)
            self.csv(raw / "key-inputs-1.csv", fields, [(1, 70, 1, 0, 4)])
            with self.assertRaisesRegex(ValueError, "runtime subtask"):
                histograms(raw, 2, 2, 8)

    def test_source_mapping_rejects_a_partition_owned_by_two_tasks(self):
        phases = dict(warm_until=1, measure_until=11)
        sample = {"wall_ms": 4}
        for i in range(4):
            sample[f"/subtasks/{i}/metrics"] = dict(vertex="Source: kafka-source", subtask=i,
                                                   values={f"topic.x-in.partition.{p}.currentOffset": "100"
                                                           for p in (i, i + 4)})
        self.assertEqual(source_assignments([sample], phases, 4), {p: p % 4 for p in range(8)})
        sample["/subtasks/1/metrics"]["values"]["topic.x-in.partition.0.currentOffset"] = "101"
        with self.assertRaisesRegex(ValueError, "reassigned"):
            source_assignments([sample], phases, 4)

    def test_handoff_requires_replicated_capacity_signature_beyond_concentration(self):
        runs = []
        details = {}
        for seed in SEEDS:
            for hot, p in CELLS:
                row = dict(condition(hot, p, seed, "confirmation"), **dict.fromkeys(METRICS, 1.0),
                           status=STABLE, errors=[], reasons=[], keyed_pattern=bool(hot))
                row.update(actual=4700, run_id=f"{row['cell']}-{seed}")
                runs.append(row)
                details[row["run_id"]] = {"histogram_totals": [hot, seed]}
        paired = comparisons(runs, details)
        self.assertEqual(len(paired), 30)
        self.assertTrue(all(row["matched"] for row in paired))
        self.assertIn("exploratory", handoff(runs, paired, True)["evaluation"])
        for row in runs:
            if row["cell"] == "h80-p2":
                row.update(status=UNSTABLE, reasons=["growing ack_minus_applied"])
        self.assertIn("capacity", handoff(runs, paired, True)["evaluation"])
        self.assertEqual(handoff(runs, paired, False)["state"], "PENDING")
        self.assertEqual(imbalance([1, 3]), dict(cv=.5, max_mean=1.5))
        self.assertEqual(imbalance([1, None]), dict(cv=None, max_mean=None))

    @staticmethod
    def csv(path, header, records):
        with path.open("w") as file:
            writer = csv.writer(file)
            writer.writerow(header)
            writer.writerows(records)


if __name__ == "__main__":
    unittest.main()
