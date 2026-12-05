"""规模倾斜的确定性 workload 生成器。

分组规模按 hot / medium / cold 三档设计（事件量与去重成员池都差异显著），
每条撤销都配对一条真实的新增行（相同 member/amount），并保证**组内任意前缀**
都满足“先增后撤”的因果顺序，因此在任意 offset 截断 / 重放都语义合法。

跨组顺序用“每轮随机洗牌的轮询合并”，保证每个组的事件贯穿整条日志
（而不是大组全部堆在前面），使任意 cut offset 的恢复都能覆盖各组增量。
"""

from __future__ import annotations

import json
import random
from bisect import bisect_left
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Optional

from .events import ADD, RETRACT
from .eventlog import EventLog


@dataclass(frozen=True)
class GroupSpec:
    key: str
    tier: str  # "hot" | "medium" | "cold"
    events: int          # 该组事件总数（新增+撤销）
    members: int         # 去重成员池大小
    partition: int       # 钉选分区
    retract_frac: float = 0.22
    value_max: int = 50  # sum 字段取值 1..value_max
    zipf_alpha: float = 1.5  # 组内成员热度倾斜（>1 越倾斜）

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "GroupSpec":
        return cls(**{k: d[k] for k in cls.__dataclass_fields__ if k in d})


@dataclass
class WorkloadSpec:
    seed: int
    scale: str
    num_partitions: int
    segment_events: int
    groups: list[GroupSpec]
    assignment: dict[str, int] = field(default_factory=dict)
    stats: dict[str, dict] = field(default_factory=dict)
    total_events: int = 0
    victim_partition: int = 0
    hot_groups: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "seed": self.seed,
            "scale": self.scale,
            "num_partitions": self.num_partitions,
            "segment_events": self.segment_events,
            "groups": [g.to_dict() for g in self.groups],
            "assignment": self.assignment,
            "stats": self.stats,
            "total_events": self.total_events,
            "victim_partition": self.victim_partition,
            "hot_groups": self.hot_groups,
        }

    def save(self, path: str | Path) -> Path:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        return path

    @classmethod
    def load(cls, path: str | Path) -> "WorkloadSpec":
        d = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls(
            seed=int(d["seed"]),
            scale=str(d.get("scale", "unknown")),
            num_partitions=int(d["num_partitions"]),
            segment_events=int(d["segment_events"]),
            groups=[GroupSpec.from_dict(g) for g in d["groups"]],
            assignment=dict(d.get("assignment", {})),
            stats=dict(d.get("stats", {})),
            total_events=int(d.get("total_events", 0)),
            victim_partition=int(d.get("victim_partition", 0)),
            hot_groups=list(d.get("hot_groups", [])),
        )

    def group_keys(self) -> list[str]:
        return [g.key for g in self.groups]

    def groups_of_partition(self, pid: int) -> list[str]:
        return [g.key for g in self.groups if g.partition == pid]


# ---------------------------------------------------------------------------
# 规模档位
# ---------------------------------------------------------------------------

def _scales() -> dict[str, dict]:
    return {
        # 冒烟 / 单元测试：几千条，段很小以强制滚动
        "quick": {
            "segment_events": 500,
            "groups": [
                ("g0", "hot", 2400, 120, 0, 1.5),
                ("g1", "hot", 1600, 80, 0, 1.5),
                ("g2", "hot", 900, 40, 0, 1.4),
                ("g3", "medium", 700, 60, 0, 1.3),
                ("g4", "medium", 500, 40, 1, 1.3),
                ("g5", "medium", 350, 25, 1, 1.2),
                ("g6", "cold", 160, 12, 2, 1.2),
                ("g7", "cold", 110, 8, 2, 1.1),
                ("g8", "cold", 70, 6, 2, 1.1),
                ("g9", "cold", 60, 5, 3, 1.1),
                ("g10", "cold", 40, 4, 3, 1.0),
                ("g11", "cold", 25, 3, 3, 1.0),
            ],
        },
        # 真实子进程演示：约 3 万条
        "demo": {
            "segment_events": 1000,
            "groups": [
                ("g0", "hot", 12000, 1500, 0, 1.6),
                ("g1", "hot", 8000, 900, 0, 1.5),
                ("g2", "hot", 5000, 500, 0, 1.4),
                ("g3", "medium", 2400, 200, 0, 1.3),
                ("g4", "medium", 1600, 120, 1, 1.3),
                ("g5", "medium", 1000, 70, 1, 1.2),
                ("g6", "cold", 400, 30, 2, 1.2),
                ("g7", "cold", 250, 20, 2, 1.1),
                ("g8", "cold", 150, 12, 2, 1.1),
                ("g9", "cold", 120, 8, 3, 1.1),
                ("g10", "cold", 80, 5, 3, 1.0),
                ("g11", "cold", 50, 3, 3, 1.0),
            ],
        },
        # 基准主档：约 31 万条，热组占绝大多数事件与状态体积
        "full": {
            "segment_events": 20_000,
            "groups": [
                ("g0", "hot", 120_000, 30_000, 0, 1.7),
                ("g1", "hot", 80_000, 18_000, 0, 1.6),
                ("g2", "hot", 50_000, 10_000, 0, 1.5),
                ("g3", "medium", 24_000, 2_500, 0, 1.4),
                ("g4", "medium", 16_000, 1_500, 1, 1.3),
                ("g5", "medium", 10_000, 800, 1, 1.2),
                ("g6", "cold", 4_000, 300, 2, 1.2),
                ("g7", "cold", 2_500, 180, 2, 1.1),
                ("g8", "cold", 1_500, 100, 2, 1.1),
                ("g9", "cold", 1_200, 80, 3, 1.1),
                ("g10", "cold", 800, 50, 3, 1.0),
                ("g11", "cold", 500, 30, 3, 1.0),
            ],
        },
    }


def default_spec(scale: str = "full", seed: int = 20261205) -> WorkloadSpec:
    if scale not in _scales():
        raise ValueError(f"unknown scale {scale!r}; choose from {sorted(_scales())}")
    cfg = _scales()[scale]
    groups = [
        GroupSpec(
            key=key,
            tier=tier,
            events=events,
            members=members,
            partition=pid,
            zipf_alpha=alpha,
        )
        for (key, tier, events, members, pid, alpha) in cfg["groups"]
    ]
    return WorkloadSpec(
        seed=seed,
        scale=scale,
        num_partitions=4,
        segment_events=cfg["segment_events"],
        groups=groups,
        assignment={g.key: g.partition for g in groups},
        victim_partition=0,
        hot_groups=[g.key for g in groups if g.tier == "hot"],
    )


# ---------------------------------------------------------------------------
# 序列生成
# ---------------------------------------------------------------------------

def _member_sampler(rng: random.Random, pool: int, alpha: float):
    weights = [1.0 / ((i + 1) ** alpha) for i in range(pool)]
    cum: list[float] = []
    acc = 0.0
    for w in weights:
        acc += w
        cum.append(acc)
    total = acc

    def sample() -> str:
        return f"u{bisect_left(cum, rng.random() * total)}"

    return sample


def _group_sequence(rng: random.Random, spec: GroupSpec) -> list[tuple[str, int, str]]:
    """生成一个组内因果合法的 (op, amount, member) 序列，长度恰为 spec.events。"""
    sample_member = _member_sampler(rng, spec.members, spec.zipf_alpha)
    total = spec.events
    n_retract = int(round(total * spec.retract_frac))
    n_add = total - n_retract

    # 1) 先生成 n_add 条新增行（每行有独立的 member/amount）
    adds: list[tuple[str, int]] = [
        (sample_member(), rng.randint(1, spec.value_max)) for _ in range(n_add)
    ]
    # 2) 随机挑选 n_retract 条新增行被撤销（1:1 配对）
    retracted_positions = set(rng.sample(range(n_add), min(n_retract, n_add)))
    # 每条撤销安排在其新增之后的某个 add 步之后发射
    due_after: dict[int, list[int]] = {i: [] for i in range(n_add)}
    for j in retracted_positions:
        after = rng.randint(j, n_add - 1)  # >= j，保证撤销晚于对应新增
        due_after[after].append(j)

    seq: list[tuple[str, int, str]] = []
    for i, (member, amount) in enumerate(adds):
        seq.append((ADD, amount, member))
        for j in due_after[i]:
            m, a = adds[j]
            seq.append((RETRACT, a, m))
    return seq


def generate_workload(
    run_dir: str | Path,
    spec: WorkloadSpec,
    *,
    clean: bool = True,
    save_spec: bool = True,
) -> WorkloadSpec:
    """把 workload 写入 ``run_dir/log`` 分段日志，并回填实际统计与 spec.json。"""
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(spec.seed)

    sequences: dict[str, list[tuple[str, int, str]]] = {}
    stats: dict[str, dict] = {}
    for gs in spec.groups:
        seq = _group_sequence(rng, gs)
        sequences[gs.key] = seq
        n_add = sum(1 for op, _, _ in seq if op == ADD)
        stats[gs.key] = {
            "tier": gs.tier,
            "partition": gs.partition,
            "planned_events": gs.events,
            "events": len(seq),
            "adds": n_add,
            "retracts": len(seq) - n_add,
            "retract_frac_actual": round((len(seq) - n_add) / max(1, len(seq)), 4),
            "member_pool": gs.members,
            "zipf_alpha": gs.zipf_alpha,
            "value_max": gs.value_max,
        }

    with EventLog.create_writer(
        run_dir, segment_events=spec.segment_events, clean=clean
    ) as log:
        queues = {k: iter(v) for k, v in sequences.items()}
        remaining = {k: len(v) for k, v in sequences.items()}
        keys = [g.key for g in spec.groups]
        global_seq = 0
        while any(n > 0 for n in remaining.values()):
            round_keys = [k for k in keys if remaining.get(k, 0) > 0]
            rng.shuffle(round_keys)
            for k in round_keys:
                if remaining[k] <= 0:
                    continue
                try:
                    op, amount, member = next(queues[k])
                except StopIteration:
                    remaining[k] = 0
                    continue
                log.add(group=k, op=op, amount=amount, member=member, ts=global_seq)
                global_seq += 1
                remaining[k] -= 1

    spec.assignment = {g.key: g.partition for g in spec.groups}
    spec.stats = stats
    spec.total_events = global_seq
    spec.hot_groups = [g.key for g in spec.groups if g.tier == "hot"]
    spec.victim_partition = 0
    if save_spec:
        spec.save(run_dir / "spec.json")
    return spec
