"""基准管线冒烟：quick 档跑完整 run_benchmark，校验产物与正确性结论。"""

import json
import tempfile
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

from distagg.benchmark import run_benchmark


class TestBenchmarkSmoke(unittest.TestCase):
    def test_quick_run_produces_report_and_charts_and_passes(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            result = run_benchmark(
                scale="quick",
                run_dir=td / "artifacts",
                report_dir=td / "reports",
                make_charts=True,
            )
            self.assertTrue(result["all_primary_correct"])
            self.assertTrue(result["naive_negative_control_fails_as_expected"])
            self.assertTrue(result["migration_probe"]["apply_once_accounting_ok"])
            self.assertTrue(result["migration_probe"]["cluster_final_correct"])

            jpath = Path(result["json_path"])
            self.assertTrue(jpath.exists())
            data = json.loads(jpath.read_text(encoding="utf-8"))
            self.assertEqual(len(data["strategy_rows"]), 4)

            rpath = Path(result["report_path"])
            self.assertTrue(rpath.exists())
            md = rpath.read_text(encoding="utf-8")
            self.assertIn("整分区迁移", md)
            self.assertIn("按热组重建", md)
            self.assertIn("REPORT", md.upper()) or self.assertIn("实验报告", md)

            for key in ("recovery", "groups"):
                svg = Path(result["chart_paths"][key])
                self.assertTrue(svg.exists(), msg=str(svg))
                # SVG 必须是良构 XML
                ET.parse(svg)


if __name__ == "__main__":
    unittest.main()
