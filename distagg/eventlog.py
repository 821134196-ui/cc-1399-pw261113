"""分段、只追加、已确认的输入日志（source of truth）。

布局::

    <run_dir>/log/
        meta.json                 # {"next_seq": N, "segment_events": K, ...}
        seg-000000.jsonl          # seq [0, K)
        seg-000001.jsonl          # seq [K, 2K)
        ...

设计要点
--------
* 只有 ``commit()``（flush + fsync + 原子写 meta）之后的事件才算“已确认”，
  丢失键状态的重建只能读这里的数据；
* seq 全局连续、与行位置一一对应，因此检查点 offset 可以精确界定
  “快照已包含到哪一条”，重放区间 ``(cp, target]`` 不重不漏；
* 按 seq 区间只打开相关段（类似 Kafka segment），扫描器统计物理读取字节、
  解析行数、命中行数，用于公平度量恢复开销；
* 纯标准库、文件-backed，因此新工作进程（甚至另一个 OS 进程）可以直接打开。
"""

from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Iterator, Optional, Sequence

from .events import Event

DEFAULT_SEGMENT_EVENTS = 20_000
META_NAME = "meta.json"
SEG_PREFIX = "seg-"
SEG_SUFFIX = ".jsonl"


@dataclass
class ScanStats:
    """一次扫描的 IO / 过滤计数。"""

    bytes_read: int = 0
    #: 打开的段文件中实际解析的行数（含区间起点之前被跳过的前缀行）
    records_scanned: int = 0
    #: 通过 seq 区间与 group 过滤、真正产出的事件数
    records_matched: int = 0
    segments_opened: int = 0

    def add(self, other: "ScanStats") -> None:
        self.bytes_read += other.bytes_read
        self.records_scanned += other.records_scanned
        self.records_matched += other.records_matched
        self.segments_opened += other.segments_opened


def segment_name(index: int) -> str:
    return f"{SEG_PREFIX}{index:06d}{SEG_SUFFIX}"


def parse_segment_index(name: str) -> Optional[int]:
    if not (name.startswith(SEG_PREFIX) and name.endswith(SEG_SUFFIX)):
        return None
    try:
        return int(name[len(SEG_PREFIX) : -len(SEG_SUFFIX)])
    except ValueError:
        return None


@dataclass
class Scanner:
    """对 :class:`EventLog` 的一次区间/分组扫描，可迭代出 :class:`Event`。"""

    log_dir: Path
    segment_events: int
    next_seq: int
    from_seq: int = 0
    to_seq: Optional[int] = None
    groups: Optional[frozenset[str]] = None
    stats: ScanStats = field(default_factory=ScanStats)

    def __iter__(self) -> Iterator[Event]:
        return self._iterate()

    def _segment_range(self) -> tuple[int, int]:
        """返回需要打开的段索引闭区间 [first, last]。"""
        k = max(1, self.segment_events)
        lo = max(0, self.from_seq // k)
        end = self.next_seq if self.to_seq is None else min(self.to_seq, self.next_seq)
        if end <= self.from_seq:
            return lo, lo - 1  # 空区间
        hi = max(lo, (end - 1) // k)
        return lo, hi

    def _iterate(self) -> Iterator[Event]:
        to = self.next_seq if self.to_seq is None else min(self.to_seq, self.next_seq)
        if self.from_seq >= to:
            return
        first, last = self._segment_range()
        for seg_idx in range(first, last + 1):
            path = self.log_dir / segment_name(seg_idx)
            if not path.exists():
                continue
            self.stats.segments_opened += 1
            with open(path, "rb") as fh:
                for raw in fh:
                    self.stats.bytes_read += len(raw)
                    line = raw.strip()
                    if not line:
                        continue
                    self.stats.records_scanned += 1
                    ev = Event.from_line(line)
                    if ev.seq < self.from_seq:
                        continue
                    if ev.seq >= to:
                        return
                    if self.groups is not None and ev.group not in self.groups:
                        continue
                    self.stats.records_matched += 1
                    yield ev


class EventLog:
    """已确认输入日志。

    写侧用 :meth:`add` / :meth:`commit`；读侧用 :meth:`scan`。
    同一个目录可以被新进程以只读方式重新打开。
    """

    def __init__(self, root: str | Path, *, segment_events: int = DEFAULT_SEGMENT_EVENTS):
        self.root = Path(root)
        self.dir = self.root / "log"
        self.segment_events = segment_events
        self._fh = None
        self._seg_index = 0
        self._seg_count = 0
        self._next_seq = 0
        self._closed = False

    # ------------------------------------------------------------------ write
    @classmethod
    def create_writer(
        cls, root: str | Path, *, segment_events: int = DEFAULT_SEGMENT_EVENTS, clean: bool = True
    ) -> "EventLog":
        """创建（或清空）一个日志目录并返回写侧句柄。"""
        log = cls(root, segment_events=segment_events)
        if clean and log.dir.exists():
            for child in sorted(log.dir.iterdir()):
                if child.is_file():
                    child.unlink()
                else:
                    import shutil

                    shutil.rmtree(child)
        log.dir.mkdir(parents=True, exist_ok=True)
        log._open_segment(0)
        return log

    def _open_segment(self, index: int) -> None:
        if self._fh is not None:
            self._fh.close()
        self._seg_index = index
        self._seg_count = 0
        path = self.dir / segment_name(index)
        self._fh = open(path, "w", encoding="utf-8", buffering=1 << 16)

    def add(
        self,
        group: str,
        op: str,
        amount: int,
        member: str,
        ts: int = 0,
    ) -> Event:
        """追加一条事件，分配下一个连续 seq（写入缓冲，commit 后才确认）。"""
        if self._closed or self._fh is None:
            raise RuntimeError("log writer is closed")
        if self._seg_count >= self.segment_events:
            self._open_segment(self._seg_index + 1)
        ev = Event(
            seq=self._next_seq,
            group=group,
            op=op,
            amount=amount,
            member=member,
            ts=ts or self._next_seq,
        )
        self._fh.write(ev.to_line() + "\n")
        self._next_seq += 1
        self._seg_count += 1
        return ev

    def append_events(self, events: Iterable[Event]) -> int:
        """按给定顺序追加已构造事件（其 seq 必须与当前 next_seq 衔接）。"""
        n = 0
        for ev in events:
            if ev.seq != self._next_seq:
                raise ValueError(
                    f"event seq {ev.seq} does not match next_seq {self._next_seq}"
                )
            self.add(ev.group, ev.op, ev.amount, ev.member, ev.ts)
            n += 1
        return n

    def commit(self) -> None:
        """刷盘并原子写 meta —— 此后事件对恢复进程可见且视为已确认。"""
        if self._fh is not None:
            self._fh.flush()
            os.fsync(self._fh.fileno())
        meta = {
            "version": 1,
            "next_seq": self._next_seq,
            "segment_events": self.segment_events,
            "segments": [
                segment_name(i) for i in range(self._seg_index + 1)
            ],
        }
        tmp = self.dir / (META_NAME + ".tmp")
        final = self.dir / META_NAME
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(meta, fh, separators=(",", ":"))
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, final)

    def close(self) -> None:
        if self._closed:
            return
        try:
            self.commit()
        finally:
            if self._fh is not None:
                self._fh.close()
                self._fh = None
            self._closed = True

    def __enter__(self) -> "EventLog":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    # ------------------------------------------------------------------- read
    @classmethod
    def open_reader(cls, root: str | Path) -> "EventLog":
        """以只读方式打开一个已提交的日志目录（可在新进程中调用）。"""
        log = cls(root)
        log._load_meta()
        return log

    def _load_meta(self) -> None:
        meta_path = self.dir / META_NAME
        if meta_path.exists():
            with open(meta_path, "r", encoding="utf-8") as fh:
                meta = json.load(fh)
            self._next_seq = int(meta["next_seq"])
            self.segment_events = int(meta.get("segment_events", DEFAULT_SEGMENT_EVENTS))
            return
        # 没有 meta 时从段文件恢复计数（兼容手写/异常场景）
        total = 0
        k = self.segment_events
        for path in sorted(self.dir.glob(SEG_PREFIX + "*" + SEG_SUFFIX)):
            with open(path, "rb") as fh:
                total += sum(1 for _ in fh)
        self._next_seq = total
        self.segment_events = k

    @property
    def next_seq(self) -> int:
        """日志中已确认事件总数（下一个 seq）。"""
        return self._next_seq

    def scan(
        self,
        from_seq: int = 0,
        to_seq: Optional[int] = None,
        groups: Optional[Sequence[str] | frozenset[str] | set[str]] = None,
    ) -> Scanner:
        """扫描 ``[from_seq, to_seq)``；``groups`` 非空时只产出这些分组。"""
        g = None if groups is None else frozenset(groups)
        return Scanner(
            log_dir=self.dir,
            segment_events=self.segment_events,
            next_seq=self._next_seq,
            from_seq=max(0, int(from_seq)),
            to_seq=None if to_seq is None else int(to_seq),
            groups=g,
        )

    def read_all(self, groups=None) -> list[Event]:
        return list(self.scan(groups=groups))

    def group_event_counts(self) -> dict[str, int]:
        """一次全扫描统计每个分组的事件数（热组排名依据之一）。"""
        counts: dict[str, int] = {}
        for ev in self.scan():
            counts[ev.group] = counts.get(ev.group, 0) + 1
        return counts
