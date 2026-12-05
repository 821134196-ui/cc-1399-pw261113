"""分段日志：seq 连续性、段滚动、区间/分组扫描、跨“进程”重开可见。"""

import tempfile
import unittest
from pathlib import Path

from distagg.eventlog import EventLog, segment_name


class TestEventLog(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.root = Path(self._td.name) / "run"

    def tearDown(self):
        self._td.cleanup()

    def _write(self, n: int, seg: int, groups=("g0", "g1")):
        with EventLog.create_writer(self.root, segment_events=seg) as log:
            for i in range(n):
                log.add(group=groups[i % len(groups)], op="a",
                        amount=(i % 7) + 1, member=f"u{i % 13}")
        return EventLog.open_reader(self.root)

    def test_segment_rolling_and_contiguous_seq(self):
        log = self._write(130, 50)
        self.assertEqual(log.next_seq, 130)
        seg_files = sorted(p.name for p in (self.root / "log").glob("seg-*.jsonl"))
        self.assertEqual(seg_files, [segment_name(0), segment_name(1), segment_name(2)])
        events = log.read_all()
        self.assertEqual([e.seq for e in events], list(range(130)))
        self.assertEqual(events[0].group, "g0")
        self.assertEqual(events[-1].member, f"u{129 % 13}")

    def test_range_scan_counts_and_filter(self):
        log = self._write(130, 50)
        sc = log.scan(from_seq=40, to_seq=120)
        events = list(sc)
        self.assertEqual([e.seq for e in events][0], 40)
        self.assertEqual([e.seq for e in events][-1], 119)
        self.assertEqual(len(events), 80)
        # 打开了段 0/1/2；到达 to_seq=120 即停止，实际解析 0..120 共 121 行
        self.assertEqual(sc.stats.records_scanned, 121)
        self.assertEqual(sc.stats.records_matched, 80)
        self.assertEqual(sc.stats.segments_opened, 3)
        self.assertGreater(sc.stats.bytes_read, 0)

    def test_group_filter(self):
        log = self._write(100, 25, groups=("g0", "g1", "g2"))
        ev_g0 = list(log.scan(groups={"g0"}))
        self.assertTrue(ev_g0)
        self.assertTrue(all(e.group == "g0" for e in ev_g0))
        # 轮询写入 i%3：g0 出现在 seq 0,3,...99 -> 34 条
        self.assertEqual(len(ev_g0), 34)
        sc = log.scan(groups=["g1", "g2"])
        evs = list(sc)
        self.assertEqual(sc.stats.records_matched, 66)
        self.assertEqual(len(evs), 66)
        self.assertTrue(all(e.group in ("g1", "g2") for e in evs))

    def test_reopen_in_new_reader_sees_committed_data(self):
        # 写侧关闭（commit+fsync）后，用全新 reader 对象打开同一目录
        self._write(50, 10)
        log2 = EventLog.open_reader(self.root)
        self.assertEqual(log2.next_seq, 50)
        self.assertEqual(len(log2.read_all()), 50)

    def test_empty_range(self):
        log = self._write(10, 5)
        sc = log.scan(from_seq=20, to_seq=30)
        self.assertEqual(list(sc), [])
        self.assertEqual(sc.stats.records_matched, 0)


if __name__ == "__main__":
    unittest.main()
