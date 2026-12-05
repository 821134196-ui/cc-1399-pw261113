"""工作进程：持有若干分区的组状态，执行增量应用、检查点与恢复。

这里的 ``Worker`` 是一个可被整体替换的执行单元的模型；它只持有内存状态，
所有持久化都通过 :class:`EventLog` / :class:`CheckpointStore` 完成，
因此“换工作进程”= 用同一个 run 目录新建一个 ``Worker`` 并加载检查点/重放日志。
"""

from __future__ import annotations

from collections import defaultdict
from typing import Dict, Iterable, Optional

from .eventlog import Scanner
from .partition import Partitioner
from .state import GroupState, Snapshot
from .events import Event


class PartitionFenced(RuntimeError):
    """分区/组已从该 Worker 迁走（fence），迟到事件不得再应用到旧聚合。"""


class NoOwnerError(RuntimeError):
    """事件路由到的分区当前没有归属 Worker。"""


class Worker:
    def __init__(self, worker_id: str, partitioner: Optional[Partitioner] = None):
        self.id = worker_id
        self.partitioner = partitioner
        #: partition_id -> group_key -> GroupState
        self.states: Dict[int, Dict[str, GroupState]] = defaultdict(dict)
        #: partition_id -> 已应用的最大全局 seq
        self.applied_seq: Dict[int, int] = {}
        #: partition_id -> 该 Worker 亲自 apply 的事件数（快照恢复不计入）
        self.events_by_partition: Dict[int, int] = defaultdict(int)
        #: group_key -> 亲自 apply 的事件数
        self.events_by_group: Dict[str, int] = defaultdict(int)
        #: 每次 Event->GroupState.apply 的次数（每条事件 1 次）
        self.apply_calls = 0
        #: 被 fence 的分区 / 组（迁移后旧端拒绝写入，杜绝双算）
        self.fenced_partitions: set[int] = set()
        self.fenced_groups: set[str] = set()
        self.snapshots_restored = 0

    # ------------------------------------------------------------- state access
    def group_state(self, pid: int, group: str) -> GroupState:
        return self.states[pid].setdefault(group, GroupState(group=group))

    def partition_groups(self, pid: int) -> Dict[str, GroupState]:
        return self.states.get(pid, {})

    # ------------------------------------------------------------------ apply
    def apply_event(self, e: Event, pid: Optional[int] = None) -> GroupState:
        if pid is None:
            if self.partitioner is None:
                raise ValueError("pid must be given when worker has no partitioner")
            pid = self.partitioner.partition_of(e.group)
        if pid in self.fenced_partitions or e.group in self.fenced_groups:
            raise PartitionFenced(
                f"worker {self.id} is fenced for partition {pid} / group {e.group!r}; "
                "late event must go to the migrated owner"
            )
        gs = self.group_state(pid, e.group)
        gs.apply(e)
        self.applied_seq[pid] = max(self.applied_seq.get(pid, -1), e.seq)
        self.events_by_partition[pid] += 1
        self.events_by_group[e.group] += 1
        self.apply_calls += 1
        return gs

    def apply_scan(self, scanner: Scanner) -> int:
        """应用一个扫描器产出的全部事件，返回应用条数。"""
        n = 0
        for e in scanner:
            self.apply_event(e)
            n += 1
        return n

    # ------------------------------------------------------------- checkpoint
    def checkpoint_partition(self, pid: int) -> Snapshot:
        groups = {g: st.clone() for g, st in self.states.get(pid, {}).items()}
        return Snapshot(
            scope="partition",
            partition=pid,
            offset=self.applied_seq.get(pid, -1),
            groups=groups,
        )

    def checkpoint_group(self, pid: int, group: str) -> Snapshot:
        st = self.states[pid][group].clone()
        return Snapshot(
            scope="group",
            partition=pid,
            offset=st.last_seq,
            groups={group: st},
        )

    # --------------------------------------------------------------- restore
    def restore_snapshot(self, snap: Snapshot) -> None:
        """用快照恢复状态（历史聚合直接物化，不重新 apply 历史事件）。"""
        if snap.scope == "partition":
            self.states[snap.partition] = {g: s.clone() for g, s in snap.groups.items()}
            self.applied_seq[snap.partition] = snap.offset
        elif snap.scope == "group":
            pid = snap.partition
            for g, st in snap.groups.items():
                self.states[pid][g] = st.clone()
            self.applied_seq[pid] = max(self.applied_seq.get(pid, -1), snap.offset)
        else:  # pragma: no cover
            raise ValueError(f"unknown snapshot scope {snap.scope!r}")
        self.snapshots_restored += 1

    def restore_group_subset(self, snap: Snapshot, groups: Iterable[str]) -> Snapshot:
        """只恢复快照中的若干组（混合策略：冷组走状态迁移）。

        返回仅含这些组的子快照（用于度量实际传输载荷）。
        """
        wanted = frozenset(groups)
        subset = Snapshot(
            scope=snap.scope,
            partition=snap.partition,
            offset=snap.offset,
            groups={g: s.clone() for g, s in snap.groups.items() if g in wanted},
        )
        self.restore_snapshot(subset)
        return subset

    # ------------------------------------------------------------------ fence
    def fence_partition(self, pid: int) -> None:
        self.fenced_partitions.add(pid)

    def fence_group(self, group: str) -> None:
        self.fenced_groups.add(group)

    def counts_snapshot(self, pid: int) -> dict[str, dict]:
        return {
            g: {"sum": st.total, "distinct": st.distinct, "last_seq": st.last_seq}
            for g, st in sorted(self.partition_groups(pid).items())
        }
