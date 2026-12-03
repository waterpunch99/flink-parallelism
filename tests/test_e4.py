import sys
import unittest
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from e4_fixture import fixture, oracle, topology


class E4Test(unittest.TestCase):
    def test_fixture_boundaries_and_offsets(self):
        data, offsets = fixture()
        self.assertEqual(offsets, [44] * 6 + [43, 0])
        self.assertEqual(len(set(r[1] for r in data)), len(data))
        for part, stop in enumerate(offsets):
            self.assertEqual([r[1] // 8 for r in data if r[1] % 8 == part], list(range(stop)))
        cells = oracle(data, 32)
        self.assertEqual(sum(v[0] for v in cells.values()), 300)
        self.assertEqual(cells[7, 30000, 35000][:2], [7, 21])
        self.assertTrue(all(start not in (15000, 20000, 25000) for _, start, _ in cells))

    def test_four_expected_physical_graphs(self):
        signatures = [(tuple(nodes), frozenset(edges)) for nodes, edges in map(topology, "ABCD")]
        self.assertEqual(len(set(signatures)), 4)
        self.assertEqual([Counter(e[2] for e in edges)["HASH"] for _, edges in signatures], [1, 1, 2, 1])
