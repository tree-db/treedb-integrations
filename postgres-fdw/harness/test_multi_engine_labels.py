"""Public names in the multi-engine comparison."""

import unittest

import bench_multi_engine_vs_pg as bench


class TestEmbeddedSQLLabels(unittest.TestCase):
    def test_markdown_and_help(self):
        htap = dict(rows=100, load_rows_s=20, groupby_p50_ms=1, groupby_p95_ms=2,
                    point_p50_us=4, point_p95_us=8)
        vector = dict(rows=50, dim=128, load_rows_s=10, ann_p50_ms=2, ann_p95_ms=3)
        table = bench.format_markdown(htap, vector, None, None)
        self.assertIn("TreeDB Embedded SQL", bench.__doc__)
        self.assertIn("TreeDB Embedded SQL", table.splitlines()[0])
        self.assertIn("| TreeDB Embedded SQL | PostgreSQL 17 |", table)
