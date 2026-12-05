"""分组到分区的稳定映射。

使用 blake2b 截断 64 位做哈希 —— 不依赖 Python 进程随机化的 ``hash()``，
保证换工作进程 / 跨机器时同一分组键落到同一分区。也支持显式钉选
（用于构造“热分区”实验场景）。
"""

from __future__ import annotations

import hashlib
from typing import Mapping, Optional, Sequence


def stable_hash64(key: str) -> int:
    """对字符串键返回稳定的 64 位无符号整数（跨进程一致）。"""
    digest = hashlib.blake2b(key.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, byteorder="little", signed=False)


class Partitioner:
    def __init__(
        self,
        num_partitions: int,
        assignment: Optional[Mapping[str, int]] = None,
    ):
        if num_partitions < 1:
            raise ValueError("num_partitions must be >= 1")
        self.num_partitions = num_partitions
        self.assignment: dict[str, int] = dict(assignment or {})
        for g, p in self.assignment.items():
            if not (0 <= p < num_partitions):
                raise ValueError(f"group {g!r} assigned to bad partition {p}")

    def partition_of(self, group: str) -> int:
        pinned = self.assignment.get(group)
        if pinned is not None:
            return pinned
        return stable_hash64(group) % self.num_partitions

    def groups_by_partition(self, groups: Sequence[str]) -> dict[int, list[str]]:
        out: dict[int, list[str]] = {p: [] for p in range(self.num_partitions)}
        for g in groups:
            out[self.partition_of(g)].append(g)
        return out

    def describe(self) -> dict:
        return {
            "num_partitions": self.num_partitions,
            "hash": "blake2b-64-mod",
            "assignment": dict(sorted(self.assignment.items())),
        }
