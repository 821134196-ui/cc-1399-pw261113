"""故障 / 换进程后的恢复策略与开销度量。

四种路径（前两种是题目要求对比的主策略）：

* :func:`recover_partition_migrate` —— **迁移整个分区**：
  加载该分区最新完整检查点（所有组的物化聚合），只重放
  ``(checkpoint_offset, target]`` 的增量。开销 ∝ 分区状态体积 + 增量事件。

* :func:`rebuild_partition_by_groups` —— **按热组重建**：
  不迁移任何聚合状态，新 Worker 只从**已确认日志**按组重放（热组优先排序、
  成本单列），从零重建分区内全部键状态。开销 ∝ 该分区输入事件量。

* :func:`recover_hybrid` —— 混合（实践中的逐组最优选择）：
  热组从日志全量重建（其状态体积往往远大于事件重放成本？反之亦然，由数据决定），
  冷组加载检查点子集 + 增量重放。

* :func:`recover_naive_double` —— 负对照：
  加载快照后又把整段历史重放一遍（“旧聚合与新聚合各算一遍”），
  既浪费又会因重复 apply 导致结果错误，用来固化迁移 cut-over 的必要性。

所有函数都只读取 ``EventLog``（已确认输入）与 ``CheckpointStore``
（由已确认输入物化的快照）；不接受任何来自已死亡进程内存的状态。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Optional, Sequence

from .checkpoint import CheckpointStore
from .eventlog import EventLog
from .oracle import Oracle, verify_states
from .state import GroupState
from .worker import Worker


@dataclass
class RecoveryMetrics:
    strategy: str
    description: str
    target_seq: int
    checkpoint_offset: Optional[int] = None
    checkpoint_path: Optional[str] = None
    #: 实际恢复/传输的聚合状态载荷字节（快照 JSON）
    state_bytes_loaded: int = 0
    #: 检查点文件在磁盘上的物理字节（整分区文件）
    checkpoint_file_bytes: int = 0
    group_states_loaded: int = 0
    ref_entries_loaded: int = 0
    #: 扫描器物理读取的日志字节
    log_bytes_read: int = 0
    records_scanned: int = 0
    records_matched: int = 0
    #: 真正 apply 的事件条数（= 聚合计算工作量）
    events_replayed: int = 0
    apply_calls: int = 0
    segments_opened: int = 0
    wall_seconds: float = 0.0
    hot_groups: list[str] = field(default_factory=list)
    per_group_events: dict[str, int] = field(default_factory=dict)
    per_group_final: dict[str, dict] = field(default_factory=dict)
    correct: bool = False
    mismatches: list[str] = field(default_factory=list)
    extra: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return dict(self.__dict__)


@dataclass
class RecoveryOutcome:
    strategy: str
    worker: Worker
    pid: int
    metrics: RecoveryMetrics
    mismatches: list[str] = field(default_factory=list)

    @property
    def correct(self) -> bool:
        return not self.mismatches

    def counts(self) -> dict[str, dict]:
        return self.worker.counts_snapshot(self.pid)


def _apply_to_pid(worker: Worker, scanner, pid: int) -> int:
    n = 0
    for ev in scanner:
        worker.apply_event(ev, pid=pid)
        n += 1
    return n


def _final_counts(worker: Worker, pid: int, groups: Sequence[str]) -> dict[str, dict]:
    out: dict[str, dict] = {}
    for g in groups:
        st = worker.partition_groups(pid).get(g)
        if st is None:
            out[g] = {"sum": 0, "distinct": 0, "last_seq": -1}
        else:
            out[g] = {"sum": st.total, "distinct": st.distinct, "last_seq": st.last_seq}
    return out


def _verify(outcome: RecoveryOutcome, oracle: Oracle, groups: Sequence[str]) -> None:
    states: dict[str, GroupState] = outcome.worker.partition_groups(outcome.pid)
    outcome.mismatches = verify_states(states, oracle, groups=list(groups))
    outcome.metrics.mismatches = list(outcome.mismatches)
    outcome.metrics.correct = not outcome.mismatches


# ---------------------------------------------------------------------------
# 策略 A：迁移整个分区
# ---------------------------------------------------------------------------

def recover_partition_migrate(
    log: EventLog,
    ckpt: CheckpointStore,
    pid: int,
    pid_groups: Sequence[str],
    hot_groups: Optional[Sequence[str]] = None,
    target_seq: Optional[int] = None,
    worker_id: str = "recovered-partition",
) -> RecoveryOutcome:
    target = log.next_seq if target_seq is None else target_seq
    t0 = time.perf_counter()

    found = ckpt.latest_partition(pid)
    if found is None:
        raise FileNotFoundError(
            f"no checkpoint for partition {pid}; partition-migrate recovery impossible"
        )
    snap, path = found
    cp = snap.offset
    file_bytes = CheckpointStore.file_bytes(path)

    worker = Worker(worker_id)
    worker.restore_snapshot(snap)

    scanner = log.scan(from_seq=cp + 1, to_seq=target, groups=list(pid_groups))
    applied = _apply_to_pid(worker, scanner, pid)

    wall = time.perf_counter() - t0
    m = RecoveryMetrics(
        strategy="partition_migrate",
        description="迁移整个分区：加载完整分区检查点 + 仅重放 checkpoint 之后的增量",
        target_seq=target,
        checkpoint_offset=cp,
        checkpoint_path=str(path),
        state_bytes_loaded=snap.encoded_bytes(),
        checkpoint_file_bytes=file_bytes,
        group_states_loaded=snap.group_count(),
        ref_entries_loaded=snap.ref_entry_count(),
        log_bytes_read=scanner.stats.bytes_read,
        records_scanned=scanner.stats.records_scanned,
        records_matched=scanner.stats.records_matched,
        events_replayed=applied,
        apply_calls=worker.apply_calls,
        segments_opened=scanner.stats.segments_opened,
        wall_seconds=wall,
        hot_groups=list(hot_groups or []),
        per_group_events=dict(worker.events_by_group),
        per_group_final=_final_counts(worker, pid, pid_groups),
        extra={"delta_range": [cp + 1, target]},
    )
    return RecoveryOutcome(strategy=m.strategy, worker=worker, pid=pid, metrics=m)


# ---------------------------------------------------------------------------
# 策略 B：按热组（组粒度）从已确认日志重建
# ---------------------------------------------------------------------------

def rebuild_partition_by_groups(
    log: EventLog,
    pid: int,
    pid_groups: Sequence[str],
    hot_groups: Optional[Sequence[str]] = None,
    target_seq: Optional[int] = None,
    worker_id: str = "rebuilt-hot-groups",
) -> RecoveryOutcome:
    """不使用任何快照；对分区内每个组，从日志中该组的事件子序列重建状态。

    实现上用一次带 group 过滤的顺序扫描（保持全局 seq 顺序，加法聚合与引用
    计数对顺序天然可交换），并在 worker 中按组统计 apply 成本；热组由
    ``hot_groups`` 指定并在报告中单列其事件量与重建结果。
    """
    target = log.next_seq if target_seq is None else target_seq
    hot = list(hot_groups or [])
    t0 = time.perf_counter()

    worker = Worker(worker_id)
    scanner = log.scan(from_seq=0, to_seq=target, groups=list(pid_groups))
    applied = _apply_to_pid(worker, scanner, pid)

    wall = time.perf_counter() - t0
    per_group = dict(worker.events_by_group)
    hot_events = sum(per_group.get(g, 0) for g in hot)
    m = RecoveryMetrics(
        strategy="hot_group_rebuild",
        description="按热组重建：不迁移状态，仅靠已确认输入按组重放（热组成本单列）",
        target_seq=target,
        state_bytes_loaded=0,
        group_states_loaded=0,  # 全部由事件重建
        ref_entries_loaded=sum(st.distinct for st in worker.partition_groups(pid).values()),
        log_bytes_read=scanner.stats.bytes_read,
        records_scanned=scanner.stats.records_scanned,
        records_matched=scanner.stats.records_matched,
        events_replayed=applied,
        apply_calls=worker.apply_calls,
        segments_opened=scanner.stats.segments_opened,
        wall_seconds=wall,
        hot_groups=hot,
        per_group_events=per_group,
        per_group_final=_final_counts(worker, pid, pid_groups),
        extra={
            "hot_events_replayed": hot_events,
            "cold_events_replayed": applied - hot_events,
            "rebuild_order": "hot-first-ranking (single ordered scan, per-group state)",
        },
    )
    return RecoveryOutcome(strategy=m.strategy, worker=worker, pid=pid, metrics=m)


def rebuild_hot_groups_only(
    log: EventLog,
    pid: int,
    hot_groups: Sequence[str],
    target_seq: Optional[int] = None,
    worker_id: str = "rebuilt-only-hot",
) -> RecoveryOutcome:
    """只重建热组（用于进程演示 / 热键应急恢复）。"""
    target = log.next_seq if target_seq is None else target_seq
    hot = list(hot_groups)
    t0 = time.perf_counter()
    worker = Worker(worker_id)
    scanner = log.scan(from_seq=0, to_seq=target, groups=hot)
    applied = _apply_to_pid(worker, scanner, pid)
    wall = time.perf_counter() - t0
    m = RecoveryMetrics(
        strategy="hot_groups_only",
        description="仅从已确认日志重建指定热组",
        target_seq=target,
        state_bytes_loaded=0,
        ref_entries_loaded=sum(st.distinct for st in worker.partition_groups(pid).values()),
        log_bytes_read=scanner.stats.bytes_read,
        records_scanned=scanner.stats.records_scanned,
        records_matched=scanner.stats.records_matched,
        events_replayed=applied,
        apply_calls=worker.apply_calls,
        segments_opened=scanner.stats.segments_opened,
        wall_seconds=wall,
        hot_groups=hot,
        per_group_events=dict(worker.events_by_group),
        per_group_final=_final_counts(worker, pid, hot),
    )
    return RecoveryOutcome(strategy=m.strategy, worker=worker, pid=pid, metrics=m)


# ---------------------------------------------------------------------------
# 策略 C：混合（热组重放 + 冷组快照）
# ---------------------------------------------------------------------------

def recover_hybrid(
    log: EventLog,
    ckpt: CheckpointStore,
    pid: int,
    pid_groups: Sequence[str],
    hot_groups: Sequence[str],
    target_seq: Optional[int] = None,
    worker_id: str = "recovered-hybrid",
) -> RecoveryOutcome:
    target = log.next_seq if target_seq is None else target_seq
    hot = list(hot_groups)
    hot_set = frozenset(hot)
    cold = [g for g in pid_groups if g not in hot_set]

    t0 = time.perf_counter()
    found = ckpt.latest_partition(pid)
    if found is None:
        raise FileNotFoundError(f"no checkpoint for partition {pid}")
    snap, path = found
    cp = snap.offset
    file_bytes = CheckpointStore.file_bytes(path)

    worker = Worker(worker_id)
    cold_sub = worker.restore_group_subset(snap, cold)

    sc_hot = log.scan(from_seq=0, to_seq=target, groups=hot)
    n_hot = _apply_to_pid(worker, sc_hot, pid)

    sc_cold = log.scan(from_seq=cp + 1, to_seq=target, groups=cold)
    n_cold_delta = _apply_to_pid(worker, sc_cold, pid)

    wall = time.perf_counter() - t0
    m = RecoveryMetrics(
        strategy="hybrid_hot_replay_cold_snapshot",
        description="混合：热组从日志全量重建，冷组加载检查点子集并重放增量",
        target_seq=target,
        checkpoint_offset=cp,
        checkpoint_path=str(path),
        state_bytes_loaded=cold_sub.encoded_bytes(),
        checkpoint_file_bytes=file_bytes,
        group_states_loaded=cold_sub.group_count(),
        ref_entries_loaded=cold_sub.ref_entry_count(),
        log_bytes_read=sc_hot.stats.bytes_read + sc_cold.stats.bytes_read,
        records_scanned=sc_hot.stats.records_scanned + sc_cold.stats.records_scanned,
        records_matched=sc_hot.stats.records_matched + sc_cold.stats.records_matched,
        events_replayed=n_hot + n_cold_delta,
        apply_calls=worker.apply_calls,
        segments_opened=sc_hot.stats.segments_opened + sc_cold.stats.segments_opened,
        wall_seconds=wall,
        hot_groups=hot,
        per_group_events=dict(worker.events_by_group),
        per_group_final=_final_counts(worker, pid, list(pid_groups)),
        extra={
            "hot_events_replayed": n_hot,
            "cold_groups": cold,
            "cold_snapshot_bytes": cold_sub.encoded_bytes(),
            "cold_delta_events": n_cold_delta,
        },
    )
    return RecoveryOutcome(strategy=m.strategy, worker=worker, pid=pid, metrics=m)


# ---------------------------------------------------------------------------
# 负对照：快照 + 全量重放（禁止的双算）
# ---------------------------------------------------------------------------

def recover_naive_double(
    log: EventLog,
    ckpt: CheckpointStore,
    pid: int,
    pid_groups: Sequence[str],
    target_seq: Optional[int] = None,
    worker_id: str = "naive-double-compute",
) -> RecoveryOutcome:
    target = log.next_seq if target_seq is None else target_seq
    t0 = time.perf_counter()
    snap, path = ckpt.latest_partition(pid)  # type: ignore[misc]
    cp = snap.offset
    file_bytes = CheckpointStore.file_bytes(path)

    worker = Worker(worker_id)
    worker.restore_snapshot(snap)

    scanner = log.scan(from_seq=0, to_seq=target, groups=list(pid_groups))
    duplicate_prefix = 0
    applied = 0
    for ev in scanner:
        worker.apply_event(ev, pid=pid)
        applied += 1
        if ev.seq <= cp:
            duplicate_prefix += 1

    wall = time.perf_counter() - t0
    m = RecoveryMetrics(
        strategy="naive_restore_then_full_replay",
        description="负对照：加载快照后又从 seq=0 全量重放（旧/新聚合各算一遍）",
        target_seq=target,
        checkpoint_offset=cp,
        checkpoint_path=str(path),
        state_bytes_loaded=snap.encoded_bytes(),
        checkpoint_file_bytes=file_bytes,
        group_states_loaded=snap.group_count(),
        ref_entries_loaded=snap.ref_entry_count(),
        log_bytes_read=scanner.stats.bytes_read,
        records_scanned=scanner.stats.records_scanned,
        records_matched=scanner.stats.records_matched,
        events_replayed=applied,
        apply_calls=worker.apply_calls,
        segments_opened=scanner.stats.segments_opened,
        wall_seconds=wall,
        per_group_events=dict(worker.events_by_group),
        per_group_final=_final_counts(worker, pid, pid_groups),
        extra={"duplicate_prefix_applies": duplicate_prefix, "forbidden_double_compute": True},
    )
    return RecoveryOutcome(strategy=m.strategy, worker=worker, pid=pid, metrics=m)


def run_all_strategies(
    log: EventLog,
    ckpt: CheckpointStore,
    pid: int,
    pid_groups: Sequence[str],
    hot_groups: Sequence[str],
    oracle: Optional[Oracle] = None,
    target_seq: Optional[int] = None,
    *,
    include_naive: bool = True,
) -> list[RecoveryOutcome]:
    """依次运行四种恢复并（若给 oracle）做逐组正确性校验。"""
    outcomes = [
        recover_partition_migrate(log, ckpt, pid, pid_groups, hot_groups, target_seq),
        rebuild_partition_by_groups(log, pid, pid_groups, hot_groups, target_seq),
        recover_hybrid(log, ckpt, pid, pid_groups, hot_groups, target_seq),
    ]
    if include_naive:
        outcomes.append(
            recover_naive_double(log, ckpt, pid, pid_groups, target_seq)
        )
    if oracle is not None:
        for out in outcomes:
            _verify(out, oracle, pid_groups)
    return outcomes
