import sys
import tempfile
import unittest
from pathlib import Path
from xml.etree import ElementTree

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from analyze import (chart, correctness, counter_delta, delta, distribution, interpolate, metric, partition_lags,
                     regression, trend)


class AnalysisTest(unittest.TestCase):
    def test_offsets_distinguish_zero_no_record_and_unknown(self):
        end = [1] * 8
        self.assertEqual(partition_lags(end, [0, -1, None, 0, 0, 0, 0, 0], read=True),
                         [0, 1, None, 0, 0, 0, 0, 0])
        self.assertEqual(partition_lags(end, [0, -1, None, 1, 1, 1, 1, 1], read=False),
                         [1, None, None, 0, 0, 0, 0, 0])
        self.assertEqual(partition_lags([0] * 8, [0] * 8, read=True), [-1] * 8)

    def test_unavailable_metrics_are_not_zero(self):
        self.assertIsNone(metric({}, "read"))
        self.assertIsNone(metric({"a.read": "1", "b.read": "2"}, "read"))
        self.assertIsNone(metric({"read": "NaN"}, "read"))
        self.assertEqual(metric({"a.read": "0"}, "read"), 0)

    def test_delta_and_boundaries(self):
        self.assertEqual(delta(5, 5), 0)
        self.assertIsNone(delta(5, 0))
        self.assertIsNone(delta(None, 5))
        samples = [dict(t_s=-1, count=100), dict(t_s=1, count=200), dict(t_s=6, count=None)]
        self.assertEqual(interpolate(samples, "count", 0), 150)
        self.assertIsNone(interpolate(samples, "count", 5))

    def test_counter_reset_between_valid_boundaries_is_missing(self):
        samples = [dict(t_s=t, count=count) for t, count in enumerate((100, 200, 10, 300))]
        self.assertIsNone(counter_delta(samples, "count", 3))
        self.assertEqual(counter_delta(samples[:2], "count", 1), 100)

    def test_entire_trend_preserves_unstable_start(self):
        steady = [dict(t_s=t, lag=2 + (t % 2)) for t in range(91)]
        overload = [dict(t_s=t, lag=20 * min(t, 45)) for t in range(91)]
        self.assertLess(abs(trend(steady, "lag", 90)["slope"]), 0.1)
        self.assertGreater(trend(overload, "lag", 90)["growth"], 400)
        self.assertIsNone(regression([(0, 2), (0, 3)]))

    def test_percentiles_from_individual_samples(self):
        self.assertEqual(distribution(list(range(1, 101))), dict(n=100, p50=50, p95=95, p99=99))
        self.assertEqual(distribution([]), dict(n=0, p50=None, p95=None, p99=None))

    def test_oracle_detects_duplicate_missing_and_wrong_count(self):
        expected = [dict(key=4, start_ms=-5000, count=2, sum=-3, check=90)]
        actual = [expected[0] | dict(visible_ms=1, end_ms=0, partition=4)]
        end = dict(ack_warm=0, ack_measure=2, ack_tail=0, ack_after=0, attempted=2, failed=0,
                   output_rows=1, visible_events=2)
        self.assertTrue(correctness("aggregate", expected, actual, end, 2)["pass_"])
        self.assertEqual(correctness("aggregate", expected, actual * 2, end, 2)["duplicate_rows"], 1)
        self.assertEqual(correctness("aggregate", expected, [], end, 2)["missing"], 1)
        self.assertEqual(correctness("aggregate", expected, [actual[0] | {"sum": 0}], end, 2)["mismatch"], 1)
        self.assertFalse(correctness("aggregate", expected * 2, actual, end, 2)["pass_"])
        for invalid in ({"end_ms": 1}, {"partition": 5}):
            self.assertFalse(correctness("aggregate", expected, [actual[0] | invalid], end, 2)["pass_"])

    def test_plot_discontinuity_keeps_valid_svg(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fixtures.svg"
            config = dict(phase="fixture", scenario="x & y", rate=10, source_p=1, keyed_p=1,
                          sink_p=1, cpu=1, rounds=0)
            chart(path, "test-id", config, [{"t_s": 0, "ack_per_s": 10}, {"t_s": 3},
                                          {"t_s": 8, "ack_per_s": 11}], 10)
            root = ElementTree.parse(path).getroot()
            self.assertEqual(len(root.findall(".//{http://www.w3.org/2000/svg}polyline")), 2)
            self.assertIn("x &amp; y", path.read_text())


if __name__ == "__main__":
    unittest.main()
