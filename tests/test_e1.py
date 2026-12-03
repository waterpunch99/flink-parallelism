import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from e1 import STABLE, UNSTABLE, confirmation_plan, keyed_pattern
from e1_report import VERTICES, capacity, decision


def evidence(p, rate, status, seed=41, phase="confirmation", **changes):
    return dict(p=p, rate=rate, status=status, seed=seed, phase=phase,
                run_id=f"{phase}-{p}-{rate}-{seed}", control_errors=[], correct=True,
                actual=float(rate), keyed_pattern=True, keyed_near_limit=True, warm_started=True) | changes


def repeats(p, rate, status):
    return [evidence(p, rate, status, seed) for seed in (41, 42, 43)]


def task_stats(keyed_bp=0, writer_bp=0):
    return {vertex: {0: {"busy_ms_s": busy, "bp_ms_s": bp}}
            for vertex, (busy, bp) in zip(VERTICES, [(1, 620), (10, 510), (920, keyed_bp),
                                                     (10, writer_bp), (5, 0)])}


class TestE1(unittest.TestCase):
    def test_sink_pressure_or_missing_data_prevents_keyed_selection(self):
        self.assertTrue(keyed_pattern(task_stats()))
        self.assertFalse(keyed_pattern(task_stats(writer_bp=200)))
        self.assertFalse(keyed_pattern(task_stats(keyed_bp=200)))
        missing_committer = task_stats()
        del missing_committer[VERTICES[-1]]
        self.assertFalse(keyed_pattern(missing_committer))

    def test_seed_blocks_have_every_cell_and_upper_is_frozen_from_exploration(self):
        exploration = [evidence(p, 2100, STABLE, phase="exploration") for p in (1, 2, 4, 8)]
        exploration.extend(evidence(p, 4200, UNSTABLE if p == 1 else STABLE, phase="exploration")
                           for p in (1, 2, 4, 8))
        with patch("e1.vertex_stats", return_value=task_stats()):
            plan = confirmation_plan(exploration)
        self.assertEqual((plan["candidate"]["p0"], plan["candidate"]["p1"], plan["candidate"]["rate"]), (1, 2, 4200))
        self.assertEqual(len(plan["order"]), 15)
        for offset, seed in enumerate((41, 42, 43)):
            block = plan["order"][5 * offset:5 * (offset + 1)]
            self.assertEqual({run["seed"] for run in block}, {seed})
            self.assertEqual({(run["p"], run["rate"]) for run in block},
                             {(1, 2100), (1, 4200), (2, 4200), (4, 4200), (8, 4200)})

    def test_lower_bound_is_not_used_as_speedup(self):
        records = repeats(1, 2100, STABLE) + repeats(1, 4200, UNSTABLE) + repeats(2, 4200, STABLE)
        one, two, four, eight = capacity(records)
        self.assertEqual((one["bound"], two["bound"], four["bound"], eight["bound"]),
                         ("bracket", "lower", "N/A", "N/A"))
        self.assertEqual(one["actual_median"], 2100)
        self.assertIsNone(two["speedup"])
        self.assertIsNone(two["parallel_efficiency"])
        selection = decision(records, [one, two], {"candidate": {"p0": 1, "p1": 2, "rate": 4200, "run_ids": []}})
        self.assertTrue(selection["overload_confirmed"])
        self.assertEqual(selection["common_target"], 1600)
        self.assertEqual(len(selection["high_rate_pairs"]), 3)

    def test_invalid_duplicate_or_mixed_trials_do_not_confirm_bounds(self):
        stable = repeats(1, 2100, STABLE)
        upper = repeats(1, 4200, UNSTABLE)
        upper[0]["status"] = STABLE
        self.assertEqual(capacity(stable + upper)[0]["bound"], "lower")
        stable[0]["control_errors"] = ["cgroup limit"]
        self.assertEqual(capacity(stable + upper)[0]["bound"], "N/A")
        stable[0]["control_errors"] = []
        self.assertEqual(capacity(stable + [stable[0]])[0]["bound"], "N/A")
        no_publication = evidence(1, 2100, "ABORTED", warm_started=False, actual=None)
        self.assertEqual(capacity(stable + [no_publication])[0]["bound"], "lower")


if __name__ == "__main__":
    unittest.main()
