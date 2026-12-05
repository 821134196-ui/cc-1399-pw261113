"""真实子进程测试：worker_cli 的 generate/setup/recover 跨 OS 进程协作。"""

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

import distagg
from distagg.eventlog import EventLog
from distagg.oracle import Oracle
from distagg.workload import WorkloadSpec

REPO_ROOT = Path(distagg.__file__).resolve().parent.parent


class TestWorkerCliSubprocess(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.run_dir = Path(self._td.name) / "proc-run"

    def tearDown(self):
        self._td.cleanup()

    def _cli(self, *args):
        proc = subprocess.run(
            [sys.executable, "-m", "distagg.worker_cli", *args],
            cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=300,
        )
        self.assertEqual(
            proc.returncode, 0,
            msg=f"CLI {args} failed:\nSTDOUT={proc.stdout[-2000:]}\nSTDERR={proc.stderr[-2000:]}",
        )
        return proc

    def test_full_process_replacement_flow(self):
        self._cli("generate", "--run-dir", str(self.run_dir), "--scale", "quick")
        self._cli("setup", "--run-dir", str(self.run_dir), "--cut-frac", "0.5")
        setup = json.loads((self.run_dir / "setup_result.json").read_text(encoding="utf-8"))
        self.assertGreater(setup["checkpoint_offset"], 0)

        spec = WorkloadSpec.load(self.run_dir / "spec.json")
        log = EventLog.open_reader(self.run_dir)
        oracle = Oracle().apply_scan(log.scan())
        groups = spec.groups_of_partition(spec.victim_partition)

        for strategy, out_name in [
            ("partition_migrate", "a.json"),
            ("hot_group_rebuild", "b.json"),
            ("hybrid", "c.json"),
            ("hot_groups_only", "h.json"),
        ]:
            out_path = self.run_dir / out_name
            self._cli("recover", "--run-dir", str(self.run_dir),
                      "--strategy", strategy, "--out", str(out_path))
            summary = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertTrue(summary["ok"], msg=f"{strategy}: {summary['mismatches']}")
            check_groups = spec.hot_groups if strategy == "hot_groups_only" else groups
            for g in check_groups:
                got = summary["counts"][g]
                self.assertEqual(got["sum"], oracle.sums.get(g, 0), strategy)
                self.assertEqual(got["distinct"], len(oracle.refs.get(g, {})), strategy)


if __name__ == "__main__":
    unittest.main()
