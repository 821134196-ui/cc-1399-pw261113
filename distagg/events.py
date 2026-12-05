"""变更事件定义与紧凑 JSONL 序列化。"""

from __future__ import annotations

import json
from dataclasses import dataclass

#: 新增（insert / +1 行）
ADD = "a"
#: 撤销（retraction / -1 行），撤销时携带被撤销行相同的 amount 与 member
RETRACT = "r"

VALID_OPS = (ADD, RETRACT)


@dataclass(frozen=True, slots=True)
class Event:
    """一条已确认的输入变更记录。

    ``seq`` 是全局单调 offset（从 0 开始，等于其在逻辑日志中的位置）；
    ``group`` 是分组键；``amount`` 是求和字段；``member`` 是去重字段；
    ``ts`` 是生成时的逻辑时间戳（仅用于调试/排序参考，恢复以 seq 为准）。
    """

    seq: int
    group: str
    op: str
    amount: int
    member: str
    ts: int = 0

    def __post_init__(self) -> None:
        if self.op not in VALID_OPS:
            raise ValueError(f"unknown op {self.op!r} for event seq={self.seq}")
        if not isinstance(self.amount, int):
            raise TypeError(f"amount must be int, got {type(self.amount)!r}")

    def to_line(self) -> str:
        """序列化为一行紧凑 JSON（短键，控制日志体积）。"""
        return json.dumps(
            {
                "s": self.seq,
                "g": self.group,
                "o": self.op,
                "a": self.amount,
                "m": self.member,
                "t": self.ts,
            },
            separators=(",", ":"),
            ensure_ascii=False,
        )

    @classmethod
    def from_line(cls, line: str | bytes) -> "Event":
        if isinstance(line, bytes):
            line = line.decode("utf-8")
        d = json.loads(line)
        return cls(
            seq=int(d["s"]),
            group=str(d["g"]),
            op=str(d["o"]),
            amount=int(d["a"]),
            member=str(d["m"]),
            ts=int(d.get("t", 0)),
        )

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "group": self.group,
            "op": self.op,
            "amount": self.amount,
            "member": self.member,
            "ts": self.ts,
        }
