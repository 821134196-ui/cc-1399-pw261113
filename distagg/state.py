"""分组聚合状态与检查点快照的序列化。"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Dict, Optional

from .events import ADD, RETRACT, Event


@dataclass
class GroupState:
    """单个分组键的增量聚合状态。

    * ``total``：``SUM(amount)``，新增加、撤销减；
    * ``refs``：``DISTINCT member`` 的引用计数表，值为该成员当前活跃行数；
    * ``last_seq``：本分组最后应用的事件 seq，用于组级迁移/重建的 cut。
    """

    group: str
    total: int = 0
    refs: Dict[str, int] = field(default_factory=dict)
    last_seq: int = -1

    def apply(self, e: Event) -> None:
        """把一条变更事件增量应用到本组状态（O(1) 均摊）。"""
        if e.group != self.group:
            raise ValueError(f"group mismatch: state={self.group!r} event={e.group!r}")
        if e.op == ADD:
            self.total += e.amount
            self.refs[e.member] = self.refs.get(e.member, 0) + 1
        elif e.op == RETRACT:
            self.total -= e.amount
            new_count = self.refs.get(e.member, 0) - 1
            if new_count <= 0:
                # 引用归零：成员不再属于去重集合。
                self.refs.pop(e.member, None)
            else:
                self.refs[e.member] = new_count
        else:  # pragma: no cover - Event 构造时已校验
            raise ValueError(f"unknown op {e.op!r}")
        if e.seq > self.last_seq:
            self.last_seq = e.seq

    @property
    def distinct(self) -> int:
        """``COUNT(DISTINCT member)`` 的当前值。"""
        return len(self.refs)

    def clone(self) -> "GroupState":
        return GroupState(
            group=self.group,
            total=self.total,
            refs=dict(self.refs),
            last_seq=self.last_seq,
        )

    def to_dict(self) -> dict:
        return {
            "group": self.group,
            "total": self.total,
            "refs": dict(sorted(self.refs.items())),
            "last_seq": self.last_seq,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "GroupState":
        return cls(
            group=str(d["group"]),
            total=int(d.get("total", 0)),
            refs={str(k): int(v) for k, v in d.get("refs", {}).items()},
            last_seq=int(d.get("last_seq", -1)),
        )


@dataclass
class Snapshot:
    """一个分区（或单个组）在某个 offset 上的物化聚合快照。

    迁移时传输的是这份**已聚合状态**，目标端直接恢复，不需要把历史输入
    重新聚合一遍；之后只重放 ``offset`` 之后的增量。
    """

    scope: str  # "partition" | "group"
    partition: int
    offset: int
    groups: Dict[str, GroupState]
    format: str = "distagg-snapshot-v1"

    def clone(self) -> "Snapshot":
        return Snapshot(
            scope=self.scope,
            partition=self.partition,
            offset=self.offset,
            groups={g: s.clone() for g, s in self.groups.items()},
            format=self.format,
        )

    def to_json(self) -> str:
        payload = {
            "format": self.format,
            "scope": self.scope,
            "partition": self.partition,
            "offset": self.offset,
            "groups": [
                self.groups[g].to_dict() for g in sorted(self.groups.keys())
            ],
        }
        return json.dumps(payload, separators=(",", ":"), ensure_ascii=False)

    @classmethod
    def from_json(cls, text: str | bytes) -> "Snapshot":
        if isinstance(text, bytes):
            text = text.decode("utf-8")
        d = json.loads(text)
        groups = {g["group"]: GroupState.from_dict(g) for g in d.get("groups", [])}
        return cls(
            scope=str(d.get("scope", "partition")),
            partition=int(d["partition"]),
            offset=int(d["offset"]),
            groups=groups,
            format=str(d.get("format", "distagg-snapshot-v1")),
        )

    def encoded_bytes(self) -> int:
        """快照序列化后的字节数（状态迁移开销的核心度量）。"""
        return len(self.to_json().encode("utf-8"))

    def group_count(self) -> int:
        return len(self.groups)

    def ref_entry_count(self) -> int:
        """去重引用表条目总数（状态体积主要由它决定）。"""
        return sum(len(g.refs) for g in self.groups.values())

    def summary(self) -> dict:
        return {
            "scope": self.scope,
            "partition": self.partition,
            "offset": self.offset,
            "group_count": self.group_count(),
            "ref_entries": self.ref_entry_count(),
            "encoded_bytes": self.encoded_bytes(),
            "groups": {
                g: {"sum": s.total, "distinct": s.distinct, "last_seq": s.last_seq}
                for g, s in sorted(self.groups.items())
            },
        }


def state_signature(states: Dict[str, GroupState]) -> dict:
    """生成可比对的聚合签名（sum + distinct + 完整 refs）。"""
    return {
        g: {"total": s.total, "distinct": s.distinct, "refs": dict(sorted(s.refs.items()))}
        for g, s in sorted(states.items())
    }
