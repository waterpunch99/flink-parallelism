import math
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from e1 import SEEDS, STABLE, UNSTABLE
from e2 import CELLS, COMMON, HIGH, condition, order
from e2_controls import expected_graph
from e2_report import PAIR_METRICS, capacity, cpu_metrics, paired, per_record_metrics


def trials(cell, rate, status=STABLE):
    return [dict(condition(cell, rate, seed, "confirmation"), status=status, errors=[], correct=True, published=True,
                 run_id=f"{cell}-{rate}-{seed}", actual=float(rate), **dict.fromkeys(PAIR_METRICS, 1.0))
            for seed in SEEDS]


class TestE2(unittest.TestCase):
    def test_allocation_and_graph_factors(self):
        plan = order()
        self.assertEqual(len(plan["exploration"]), 1)
        self.assertEqual(len(plan["confirmation"]), 21)
        for seed in SEEDS:
            block = [r for r in plan["confirmation"] if r["seed"] == seed]
            self.assertEqual({r["cell"] for r in block if r["rate"] == COMMON}, set(CELLS))
            self.assertEqual({r["cell"] for r in block if r["rate"] == HIGH}, {"targeted", "cpu"})
        graph = {cell: expected_graph(condition(cell, COMMON, 41, "confirmation")) for cell in CELLS}
        self.assertEqual(graph["baseline"], graph["cpu"])
        self.assertEqual(graph["targeted"], graph["both"])
        self.assertIn(("keyed-window", "kafka-sink: Writer", "REBALANCE", "pipelined_bounded"),
                      graph["targeted"][1])
        self.assertEqual([vertex[1] for vertex in graph["targeted"][0]], [1, 1, 2, 1, 1])

    def test_capacity_requires_three_independent_stable_runs_and_repeated_upper(self):
        baseline = trials("baseline", COMMON)
        upper = trials("baseline", HIGH, UNSTABLE)
        row = capacity(baseline + upper[:2])[0]
        self.assertEqual(row["bound"], "lower")
        self.assertIsNone(row["capacity_per_allocated_core"])
        self.assertEqual(row["stable_actual_per_allocated_core"], COMMON / 2)
        row = capacity(baseline + upper)[0]
        self.assertEqual(row["bound"], "bracket")
        self.assertEqual(row["capacity_per_allocated_core"], COMMON / 2)
        self.assertIsNone(capacity(baseline[:2] + [baseline[0]])[0]["stable_target"])
        row = capacity(trials("baseline", COMMON, UNSTABLE) + trials("baseline", HIGH))[0]
        self.assertEqual(row["bound"], "mixed")

    def test_same_input_requires_matching_seed_actual_and_stability(self):
        targeted = trials("targeted", COMMON)
        targeted[0]["actual"] *= 1.021
        targeted[1]["status"] = UNSTABLE
        rows = paired(trials("baseline", COMMON) + targeted)
        self.assertEqual([row["stable_matched"] for row in rows], [False, False, True])
        self.assertNotIn("tm_cpu_seconds_per_million_delta", rows[0])
        self.assertEqual(rows[2]["tm_cpu_seconds_per_million_delta"], 0)

    def test_prepublication_abort_does_not_count_as_duplicate_seed(self):
        baseline = trials("baseline", COMMON)
        aborted = dict(baseline[2], run_id="aborted-before-publication", published=False,
                       status="ABORTED", correct=None, actual=None)
        self.assertEqual(capacity([aborted, *baseline])[0]["stable_target"], COMMON)
        pairs = paired([aborted, *baseline, *trials("cpu", COMMON)])
        self.assertEqual(len(pairs), 3)
        self.assertTrue(all(row["stable_matched"] for row in pairs))

    def test_allocated_and_consumed_cost_use_different_denominators(self):
        samples = []
        for t in (9, 11, 19, 21):
            # Cgroup sample timing differs from the Flink snapshot.
            samples.append(dict(wall_ms=0, tm=dict(wall_ms=str(t * 1000),
                                **{"cpu.stat": f"usage_usec {t * 1200000};nr_throttled 1;throttled_usec 3;"})))
        cpu = cpu_metrics(samples, 10000, 10)
        self.assertAlmostEqual(cpu["tm_cpu_seconds"], 12)
        self.assertIsNone(cpu["kafka_cores"])
        derived = per_record_metrics(3600, 4, cpu["tm_cores"])
        self.assertEqual(derived["applied_per_allocated_core"], 900)
        self.assertTrue(math.isclose(derived["applied_per_cpu_second"], 3000))
        self.assertIsNone(per_record_metrics(3600, 4, None)["tm_cpu_seconds_per_million"])


if __name__ == "__main__":
    unittest.main()
