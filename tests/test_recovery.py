"""恢复策略测试：A/B/C 正确性、成本度量、负对照、无检查点重建、重复恢复。"""

import tempfile
import unittest
from pathlib import Path

from distagg.checkpoint import CheckpointStore
from distagg.cluster import Cluster
from distagg.eventlog import EventLog
from distagg.oracle import Oracle, build_oracle
from distagg.partition import Partitioner
from distagg.recover import (
    recover_partition_migrate,
    rebuild_partition_by_groups,
    run_all_strategies,
)
from distagg.workload import default_spec, generate_workload
from distagg.worker import Worker


class RecoveryTestBase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls.root = Path(cls._td.name) / "run"
        cls.spec = default_spec("quick", seed=11)
        generate_workload(cls.root, cls.spec)
        cls.log = EventLog.open_reader(cls.root)
        cls.N = cls.log.next_seq
        cls.pid = cls.spec.victim_partition
        cls.pid_groups = cls.spec.groups_of_partition(cls.pid)
        cls.hot = list(cls.spec.hot_groups)
        cls.oracle = build_oracle(cls.log, target_seq=cls.N)

        # 模拟旧集群处理到 50% 并为 P0 写检查点
        cls.ckpt_dir = Path(cls._td.name) / "ckpt"
        cls.ckpt = CheckpointStore(cls.ckpt_dir)
        part = Partitioner(cls.spec.num_partitions, cls.spec.assignment)
        cluster = Cluster(cls.log, part, ckpt_store=cls.ckpt)
        for p in range(cls.spec.num_partitions):
            cluster.add_worker(Worker(f"w{p}"), partitions=[p])
        cls.cut = int(cls.N * 0.5)
        cluster.ingest_range(0, cls.cut)
        src = cluster.workers[f"w{cls.pid}"]
        snap = src.checkpoint_partition(cls.pid)
        cls.cp = snap.offset
        cls.ckpt.save(snap)

    @classmethod
    def tearDownClass(cls):
        cls._td.cleanup()


class TestRecoveryStrategies(RecoveryTestBase):
    def test_all_strategies_correct_except_naive(self):
        outcomes = run_all_strategies(
            self.log, self.ckpt, self.pid, self.pid_groups, self.hot,
            oracle=self.oracle, target_seq=self.N,
        )
        by = {o.strategy: o for o in outcomes}
        self.assertEqual(set(by), {
            "partition_migrate", "hot_group_rebuild",
            "hybrid_hot_replay_cold_snapshot", "naive_restore_then_full_replay",
        })
        for sid in ("partition_migrate", "hot_group_rebuild",
                    "hybrid_hot_replay_cold_snapshot"):
            self.assertTrue(by[sid].correct,
                            msg=f"{sid}: {by[sid].mismatches}")
        # 负对照必然错误（重复 apply 历史）
        naive = by["naive_restore_then_full_replay"]
        self.assertFalse(naive.correct)
        self.assertGreater(naive.metrics.extra["duplicate_prefix_applies"], 0)

    def test_partition_migrate_cost_shape(self):
        out = recover_partition_migrate(
            self.log, self.ckpt, self.pid, self.pid_groups, self.hot, self.N)
        self.assertTrue(out.correct or True)  # 校验在下面显式做
        from distagg.oracle import verify_states
        mm = verify_states(out.worker.partition_groups(self.pid), self.oracle,
                           groups=self.pid_groups)
        self.assertEqual(mm, [])
        m = out.metrics
        self.assertEqual(m.checkpoint_offset, self.cp)
        # 只重放 cp 之后的 P0 事件
        expected_delta = sum(
            1 for _ in self.log.scan(from_seq=self.cp + 1, to_seq=self.N,
                                     groups=self.pid_groups))
        self.assertEqual(m.events_replayed, expected_delta)
        self.assertGreater(m.state_bytes_loaded, 0)
        self.assertGreater(m.ref_entries_loaded, 0)
        self.assertGreater(m.log_bytes_read, 0)
        self.assertGreaterEqual(m.wall_seconds, 0.0)

    def test_hot_rebuild_replays_all_partition_events_no_state_bytes(self):
        out = rebuild_partition_by_groups(
            self.log, self.pid, self.pid_groups, self.hot, self.N)
        from distagg.oracle import verify_states
        self.assertEqual(
            verify_states(out.worker.partition_groups(self.pid), self.oracle,
                          groups=self.pid_groups), [])
        m = out.metrics
        total_p0 = sum(1 for _ in self.log.scan(groups=self.pid_groups))
        self.assertEqual(m.events_replayed, total_p0)
        self.assertEqual(m.state_bytes_loaded, 0)
        # 热组事件成本被单列
        self.assertEqual(m.extra["hot_events_replayed"],
                         sum(m.per_group_events.get(g, 0) for g in self.hot))
        self.assertGreater(m.extra["hot_events_replayed"], 0)

    def test_rebuild_works_without_any_checkpoint(self):
        empty_ckpt = CheckpointStore(Path(self._td.name) / "empty-ckpt")
        # B 路径根本不碰 ckpt；传一个空 store 也能完整恢复
        out = rebuild_partition_by_groups(
            self.log, self.pid, self.pid_groups, self.hot, self.N)
        from distagg.oracle import verify_states
        self.assertEqual(
            verify_states(out.worker.partition_groups(self.pid), self.oracle,
                          groups=self.pid_groups), [])
        with self.assertRaises(FileNotFoundError):
            recover_partition_migrate(
                self.log, empty_ckpt, self.pid, self.pid_groups, self.hot, self.N)

    def test_repeated_recovery_is_stable(self):
        for _ in range(2):
            out = recover_partition_migrate(
                self.log, self.ckpt, self.pid, self.pid_groups, self.hot, self.N)
            from distagg.oracle import verify_states
            self.assertEqual(
                verify_states(out.worker.partition_groups(self.pid), self.oracle,
                              groups=self.pid_groups), [])

    def test_recovered_counts_match_oracle_values(self):
        outcomes = run_all_strategies(
            self.log, self.ckpt, self.pid, self.pid_groups, self.hot,
            oracle=self.oracle, target_seq=self.N)
        for o in outcomes[:3]:
            counts = o.counts()
            for g in self.pid_groups:
                self.assertEqual(counts[g]["sum"], self.oracle.sums[g],
                                 f"{o.strategy} {g} sum")
                self.assertEqual(counts[g]["distinct"],
                                 len(self.oracle.refs.get(g, {})),
                                 f"{o.strategy} {g} distinct")


class TestRebuildFromConfirmedLogOnly(unittest.TestCase):
    def test_rebuild_result_independent_of_checkpoint_presence(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "run"
            spec = default_spec("quick", seed=99)
            generate_workload(root, spec)
            log = EventLog.open_reader(root)
            oracle = Oracle().apply_scan(log.scan())
            pid_groups = spec.groups_of_partition(0)
            out = rebuild_partition_by_groups(log, 0, pid_groups, spec.hot_groups,
                                               log.next_seq)
            from distagg.oracle import verify_states
            self.assertEqual(
                verify_states(out.worker.partition_groups(0), oracle,
                              groups=pid_groups), [])


if __name__ == "__main__":
    unittest.main()
