"""朴素参考实现与正确性校验。

Oracle 故意使用最直接的 dict 逻辑（与 :class:`GroupState` 同语义但独立书写），
对全部已确认事件做一次完整 apply，作为恢复结果的 ground truth。
"""

from __future__ import annotations

from typing import Dict, Optional

from .eventlog import EventLog
from .events import ADD, RETRACT, Event
from .state import GroupState


class Oracle:
    def __init__(self):
        self.sums: Dict[str, int] = {}
        self.refs: Dict[str, Dict[str, int]] = {}

    def apply(self, e: Event) -> None:
        if e.op == ADD:
            self.sums[e.group] = self.sums.get(e.group, 0) + e.amount
            r = self.refs.setdefault(e.group, {})
            r[e.member] = r.get(e.member, 0) + 1
        elif e.op == RETRACT:
            self.sums[e.group] = self.sums.get(e.group, 0) - e.amount
            r = self.refs.setdefault(e.group, {})
            nxt = r.get(e.member, 0) - 1
            if nxt <= 0:
                r.pop(e.member, None)
            else:
                r[e.member] = nxt
        else:  # pragma: no cover
            raise ValueError(e.op)

    def apply_scan(self, scanner) -> "Oracle":
        for e in scanner:
            self.apply(e)
        return self

    def result(self) -> Dict[str, dict]:
        return {
            g: {"sum": self.sums.get(g, 0), "distinct": len(self.refs.get(g, {}))}
            for g in set(self.sums) | set(self.refs)
        }

    def refs(self, group: str) -> Dict[str, int]:
        return self.refs.get(group, {})

    def all_groups(self) -> list[str]:
        return sorted(set(self.sums) | set(self.refs))


def build_oracle(log: EventLog, target_seq: Optional[int] = None, groups=None) -> Oracle:
    return Oracle().apply_scan(log.scan(to_seq=target_seq, groups=groups))


def verify_states(
    recovered: Dict[str, GroupState],
    oracle: Oracle,
    groups: Optional[list[str]] = None,
    *,
    check_refs: bool = True,
) -> list[str]:
    """逐组比对 sum / distinct（可选完整引用表），返回不匹配描述列表（空=正确）。"""
    mismatches: list[str] = []
    expected_groups = groups if groups is not None else oracle.all_groups()
    for g in expected_groups:
        got = recovered.get(g)
        exp_sum = oracle.sums.get(g, 0)
        exp_refs = oracle.refs.get(g, {})
        exp_distinct = len(exp_refs)
        if got is None:
            mismatches.append(f"group {g!r} missing in recovered state")
            continue
        if got.total != exp_sum:
            mismatches.append(
                f"group {g!r} sum mismatch: recovered={got.total} oracle={exp_sum}"
            )
        if got.distinct != exp_distinct:
            mismatches.append(
                f"group {g!r} distinct mismatch: recovered={got.distinct} oracle={exp_distinct}"
            )
        if check_refs and dict(sorted(got.refs.items())) != dict(sorted(exp_refs.items())):
            only_got = set(got.refs) - set(exp_refs)
            only_exp = set(exp_refs) - set(got.refs)
            diff_cnt = [
                m
                for m in set(got.refs) & set(exp_refs)
                if got.refs[m] != exp_refs[m]
            ][:5]
            mismatches.append(
                f"group {g!r} refs mismatch: only_recovered={sorted(only_got)[:5]} "
                f"only_oracle={sorted(only_exp)[:5]} count_diff={diff_cnt}"
            )
    return mismatches
