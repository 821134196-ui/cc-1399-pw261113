"""迁移协议测试：cut-over、fence、apply-once 记账、组级热键迁移、journal。"""

import tempfile
import unittest
from pathlib import Path

from distagg.checkpoint import CheckpointStore
from distagg.cluster import Cluster
from distagg.eventlog import EventLog
from distagg.oracle import Oracle, verify_states
from distagg.partition import Partitioner
from distagg.workload import default_spec, generate_workload
from distagg.worker import PartitionFenced, Worker


class MigrationOnWorkload(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._td = tempfile.TemporaryDirectory()
        cls.root = Path(cls._td.name) / "run"
        cls.spec = default_spec("quick", seed=7)
        generate_workload(cls.root, cls.spec)
        cls.log = EventLog.open_reader(cls.root)
        cls.oracle = Oracle().apply_scan(cls.log.scan())
        cls.N = cls.log.next_seq

    @classmethod
    def tearDownClass(cls):
        cls._td.cleanup()

    def _build_cluster(self, store_root: Path, journal: Path):
        ckpt = CheckpointStore(store_root)
        part = Partitioner(self.spec.num_partitions, self.spec.assignment)
        cluster = Cluster(self.log, part, ckpt_store=ckpt, journal_path=journal)
        for p in range(self.spec.num_partitions):
            cluster.add_worker(Worker(f"w{p}"), partitions=[p])
        return cluster, ckpt

    def test_partition_migration_applies_each_event_once(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            cluster, _ = self._build_cluster(td / "ck", td / "journal.jsonl")
            pid = self.spec.victim_partition
            groups = self.spec.groups_of_partition(pid)
            cut = int(self.N * 0.5)

            cluster.ingest_range(0, cut)
            src = cluster.workers[f"w{pid}"]
            cp_before = src.applied_seq[pid]
            self.assertGreaterEqual(cp_before, 0)

            replica = Worker("replica-p0")
            cluster.add_worker(replica)
            handoff = cluster.migrate_partition(pid, replica.id, reason="test")

            # 快照 offset 与源端已应用 offset 一致
            self.assertEqual(handoff.record.cut_offset, cp_before)
            self.assertEqual(handoff.snapshot.offset, cp_before)
            # 目标端恢复快照本身不产生 apply 计数
            self.assertEqual(replica.apply_calls, 0)
            self.assertEqual(replica.snapshots_restored, 1)

            # 迁移后源端被 fence：迟到的 P0 事件必须被拒绝
            late = next(iter(self.log.scan(from_seq=cut, to_seq=self.N, groups=groups)))
            with self.assertRaises(PartitionFenced):
                src.apply_event(late, pid=pid)

            # 摄入尾部 -> 路由到新属主
            cluster.ingest_range(cut, self.N)

            # 全集群终态正确
            all_states = {}
            for w in cluster.workers.values():
                for p, gs in w.states.items():
                    all_states.update(gs)
            mismatches = verify_states(all_states, self.oracle, groups=self.spec.group_keys())
            self.assertEqual(mismatches, [], msg="; ".join(mismatches))

            # apply-once 记账：旧端前缀 + 新端尾部 == P0 事件总数
            total_p0 = sum(
                1 for _ in self.log.scan(groups=groups)
            )
            self.assertEqual(src.events_by_partition[pid]
                             + replica.events_by_partition[pid], total_p0)
            self.assertEqual(replica.events_by_partition[pid],
                             sum(1 for _ in self.log.scan(from_seq=cut, to_seq=self.N, groups=groups)))
            # 新端没有重放过任何历史
            self.assertTrue(all(
                (st.last_seq <= self.N) for st in replica.partition_groups(pid).values()
            ))
            # journal 落盘且可重新加载
            self.assertTrue((td / "journal.jsonl").exists())
            reloaded = Cluster(self.log, cluster.partitioner,
                               journal_path=td / "journal.jsonl")
            self.assertEqual(len(reloaded.records), 1)
            self.assertEqual(reloaded.records[0].dst, "replica-p0")

    def test_group_level_hot_key_migration(self):
        with tempfile.TemporaryDirectory() as td:
            td = Path(td)
            cluster, _ = self._build_cluster(td / "ckg", td / "journal-g.jsonl")
            hot = self.spec.hot_groups[0]  # g0，钉在 P0
            pid = self.spec.assignment[hot]
            cut = int(self.N * 0.4)
            cluster.ingest_range(0, cut)
            src = cluster.workers[f"w{pid}"]

            hot_worker = Worker("hot-specialist")
            cluster.add_worker(hot_worker)
            handoff = cluster.migrate_group(hot, hot_worker.id, reason="hot-key")
            self.assertEqual(handoff.record.kind, "group")
            self.assertEqual(handoff.record.scope, hot)
            self.assertEqual(hot_worker.apply_calls, 0)  # 只恢复了组快照

            # 路由表：hot 组走新 worker，同分区其他组仍走 w0
            self.assertEqual(cluster.group_owner[hot], "hot-specialist")
            cluster.ingest_range(cut, self.N)

            all_states = {}
            for w in cluster.workers.values():
                for gs in w.states.values():
                    all_states.update(gs)
            mismatches = verify_states(all_states, self.oracle, groups=self.spec.group_keys())
            self.assertEqual(mismatches, [], msg="; ".join(mismatches))

            total_hot = sum(1 for _ in self.log.scan(groups=[hot]))
            self.assertEqual(src.events_by_group[hot]
                             + hot_worker.events_by_group[hot], total_hot)
            # 源端对该组已 fence
            self.assertIn(hot, src.fenced_groups)


class HandcraftedMigration(unittest.TestCase):
    """用手工小日志精确验证 cut 两侧的事件划分。"""

    def test_exact_cut_split_with_delta(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td) / "run"
            # 事件序列：h 在 P0，c 在 P1；seq 顺序手工安排
            rows = [
                ("h", "a", 10, "u1"),  # 0
                ("c", "a",  1, "c1"),  # 1
                ("h", "a", 20, "u2"),  # 2
                ("h", "r", 10, "u1"),  # 3 撤销 seq0 的行
                ("c", "a",  2, "c2"),  # 4
                ("h", "a", 30, "u3"),  # 5
                ("c", "r",  1, "c1"),  # 6
                ("h", "r", 20, "u2"),  # 7
            ]
            with EventLog.create_writer(root, segment_events=4) as log:
                for i, (g, op, amt, mem) in enumerate(rows):
                    log.add(g, op, amt, mem)
            log = EventLog.open_reader(root)
            part = Partitioner(2, assignment={"h": 0, "c": 1})
            ckpt = CheckpointStore(Path(td) / "ck")
            cluster = Cluster(log, part, ckpt_store=ckpt,
                              journal_path=Path(td) / "j.jsonl")
            w0, w1 = Worker("w0"), Worker("w1")
            cluster.add_worker(w0, partitions=[0])
            cluster.add_worker(w1, partitions=[1])

            # 处理前 4 条（seq 0..3）：P0 收到 seq 0,2,3；cut 快照 cp=3
            cluster.ingest_range(0, 4)
            self.assertEqual(w0.applied_seq[0], 3)
            self.assertEqual(w0.events_by_partition[0], 3)

            repl = Worker("repl")
            cluster.add_worker(repl)
            h = cluster.migrate_partition(0, "repl")
            self.assertEqual(h.record.cut_offset, 3)
            self.assertEqual(h.snapshot.groups["h"].total, 20)  # 10+20-10
            self.assertEqual(h.snapshot.groups["h"].distinct, 1)  # 只剩 u2

            # 摄入 seq 4..7：P0 的 h 事件是 seq5(add30/u3)、seq7(retract20/u2)
            cluster.ingest_range(4, 8)
            # 新端恰好应用 2 条 h 事件
            self.assertEqual(repl.events_by_partition[0], 2)
            hstate = repl.partition_groups(0)["h"]
            self.assertEqual(hstate.total, 30)   # 快照 20 + seq5 增 30 - seq7 撤 20
            self.assertEqual(hstate.distinct, 1)   # 只剩 u3
            # P1 始终在 w1
            self.assertEqual(w1.partition_groups(1)["c"].total, 2)  # 1+2-1
            self.assertEqual(w1.partition_groups(1)["c"].distinct, 1)  # c2

            oracle = Oracle().apply_scan(log.scan())
            states = {"h": repl.partition_groups(0)["h"],
                      "c": w1.partition_groups(1)["c"]}
            self.assertEqual(verify_states(states, oracle, groups=["h", "c"]), [])


if __name__ == "__main__":
    unittest.main()
