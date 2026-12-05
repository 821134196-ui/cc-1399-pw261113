"""协调器：分区/组到工作进程的路由，以及“迁移不双算”的交接协议。

迁移协议（分区粒度与组粒度共用同一套 cut-over 规则）::

    1. fence 源端：源 Worker 不再接受被迁范围的新事件（迟到事件会抛
       PartitionFenced，而不是悄悄再算一遍）；
    2. 源端在当前已应用 offset ``cut`` 物化快照（聚合状态本身，不是重放）；
    3. 目标端加载快照 —— 历史聚合直接恢复，**不重新聚合历史输入**；
    4. 路由表切换到目标端；此后 ``(cut, head]`` 的增量只由目标端应用一次；
    5. 迁移记录追加到持久化 journal（可审计、可用于故障后判断 cut）。

因此一次迁移中，被迁范围的每条事件在整个生命周期里恰好被 apply 一次：
历史段由旧端在迁移前 apply（体现在快照里），增量段由新端 apply。
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from .checkpoint import CheckpointStore
from .eventlog import EventLog, Scanner
from .events import Event
from .partition import Partitioner
from .state import Snapshot
from .worker import NoOwnerError, Worker


@dataclass
class MigrationRecord:
    kind: str  # "partition" | "group"
    scope: str  # 分区 id 字符串 或 分组键
    partition: int
    src: str
    dst: str
    cut_offset: int
    groups: list[str] = field(default_factory=list)
    reason: str = "rebalance"
    at: float = 0.0

    def to_dict(self) -> dict:
        return {
            "kind": self.kind,
            "scope": self.scope,
            "partition": self.partition,
            "src": self.src,
            "dst": self.dst,
            "cut_offset": self.cut_offset,
            "groups": list(self.groups),
            "reason": self.reason,
            "at": self.at,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "MigrationRecord":
        return cls(
            kind=d["kind"],
            scope=str(d["scope"]),
            partition=int(d["partition"]),
            src=str(d["src"]),
            dst=str(d["dst"]),
            cut_offset=int(d["cut_offset"]),
            groups=[str(g) for g in d.get("groups", [])],
            reason=str(d.get("reason", "rebalance")),
            at=float(d.get("at", 0.0)),
        )


@dataclass
class MigrationHandoff:
    record: MigrationRecord
    snapshot: Snapshot
    checkpoint_path: Optional[Path] = None


class Cluster:
    def __init__(
        self,
        log: EventLog,
        partitioner: Partitioner,
        ckpt_store: Optional[CheckpointStore] = None,
        journal_path: str | Path | None = None,
    ):
        self.log = log
        self.partitioner = partitioner
        self.ckpt = ckpt_store
        self.workers: dict[str, Worker] = {}
        #: partition_id -> worker_id
        self.partition_owner: dict[int, str] = {}
        #: group_key -> worker_id（组级路由覆盖，用于热键单独迁移）
        self.group_owner: dict[str, str] = {}
        self.journal_path = Path(journal_path) if journal_path else None
        self.records: list[MigrationRecord] = []
        if self.journal_path and self.journal_path.exists():
            for line in self.journal_path.read_text(encoding="utf-8").splitlines():
                if line.strip():
                    self.records.append(MigrationRecord.from_dict(json.loads(line)))

    # ------------------------------------------------------------- topology
    def add_worker(
        self,
        worker: Worker,
        partitions: Optional[list[int]] = None,
        groups: Optional[list[str]] = None,
    ) -> Worker:
        if worker.id in self.workers:
            raise ValueError(f"worker {worker.id!r} already registered")
        self.workers[worker.id] = worker
        for pid in partitions or []:
            self.partition_owner[pid] = worker.id
        for g in groups or []:
            self.group_owner[g] = worker.id
        return worker

    def owner_worker(self, event: Event) -> Worker:
        g = event.group
        if g in self.group_owner:
            wid = self.group_owner[g]
            return self.workers[wid]
        pid = self.partitioner.partition_of(g)
        wid = self.partition_owner.get(pid)
        if wid is None:
            raise NoOwnerError(f"no owner for partition {pid} (group {g!r})")
        return self.workers[wid]

    def partition_of_event(self, event: Event) -> int:
        return self.partitioner.partition_of(event.group)

    # -------------------------------------------------------------- ingest
    def dispatch(self, event: Event) -> Worker:
        pid = self.partitioner.partition_of(event.group)
        worker = self.owner_worker(event)
        worker.apply_event(event, pid=pid)
        return worker

    def ingest_scan(self, scanner: Scanner) -> int:
        n = 0
        for ev in scanner:
            self.dispatch(ev)
            n += 1
        return n

    def ingest_range(self, from_seq: int = 0, to_seq: Optional[int] = None) -> int:
        return self.ingest_scan(self.log.scan(from_seq=from_seq, to_seq=to_seq))

    # ------------------------------------------------------------ migration
    def _append_journal(self, rec: MigrationRecord) -> None:
        self.records.append(rec)
        if self.journal_path is not None:
            self.journal_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.journal_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec.to_dict(), separators=(",", ":")) + "\n")
                fh.flush()
                import os

                os.fsync(fh.fileno())

    def migrate_partition(
        self,
        pid: int,
        dst_id: str,
        *,
        reason: str = "planned-partition-migration",
        persist: bool = True,
    ) -> MigrationHandoff:
        """把整个分区 ``pid`` 从当前属主迁移到已注册的 ``dst_id`` Worker。"""
        src_id = self.partition_owner.get(pid)
        if src_id is None:
            raise NoOwnerError(f"partition {pid} has no current owner")
        if dst_id not in self.workers:
            raise KeyError(f"destination worker {dst_id!r} not registered")
        if src_id == dst_id:
            raise ValueError("source and destination must differ")
        src = self.workers[src_id]
        dst = self.workers[dst_id]

        # 1) fence 源端：cut 之后的事件不允许再落到旧聚合
        src.fence_partition(pid)

        # 2) 在 cut offset 物化状态（此时源端已按日志顺序应用到最新）
        snap = src.checkpoint_partition(pid)
        path: Optional[Path] = None
        if persist and self.ckpt is not None:
            path = self.ckpt.save(snap)

        # 3) 目标端直接恢复物化聚合（不重放历史）
        dst.restore_snapshot(snap)

        # 4) 切换路由
        self.partition_owner[pid] = dst_id
        # 若存在指向源端的组级覆盖且属于该分区，一并移交
        for g, wid in list(self.group_owner.items()):
            if wid == src_id and self.partitioner.partition_of(g) == pid:
                self.group_owner[g] = dst_id

        rec = MigrationRecord(
            kind="partition",
            scope=str(pid),
            partition=pid,
            src=src_id,
            dst=dst_id,
            cut_offset=snap.offset,
            groups=sorted(snap.groups.keys()),
            reason=reason,
            at=time.time(),
        )
        self._append_journal(rec)
        return MigrationHandoff(record=rec, snapshot=snap, checkpoint_path=path)

    def migrate_group(
        self,
        group: str,
        dst_id: str,
        *,
        reason: str = "hot-group-migration",
        persist: bool = True,
    ) -> MigrationHandoff:
        """把单个分组键（典型：热组）迁移到 ``dst_id``，其余组仍留原分区。"""
        pid = self.partitioner.partition_of(group)
        src_id = self.group_owner.get(group) or self.partition_owner.get(pid)
        if src_id is None:
            raise NoOwnerError(f"no owner for group {group!r} / partition {pid}")
        if dst_id not in self.workers:
            raise KeyError(f"destination worker {dst_id!r} not registered")
        if src_id == dst_id:
            raise ValueError("source and destination must differ")
        src = self.workers[src_id]
        dst = self.workers[dst_id]

        src.fence_group(group)
        snap = src.checkpoint_group(pid, group)
        path = None
        if persist and self.ckpt is not None:
            path = self.ckpt.save(snap)
        dst.restore_snapshot(snap)
        self.group_owner[group] = dst_id

        rec = MigrationRecord(
            kind="group",
            scope=group,
            partition=pid,
            src=src_id,
            dst=dst_id,
            cut_offset=snap.offset,
            groups=[group],
            reason=reason,
            at=time.time(),
        )
        self._append_journal(rec)
        return MigrationHandoff(record=rec, snapshot=snap, checkpoint_path=path)
