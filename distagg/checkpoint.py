"""检查点存储：快照原子落盘、按分区找最新检查点。"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Optional

from .state import Snapshot

_PART_CKPT_RE = re.compile(r"^p(\d+)-(\d+)\.json$")
_GROUP_CKPT_RE = re.compile(r"^g-(.+)-(\d+)\.json$")


class CheckpointStore:
    """``<run_dir>/ckpt/`` 下的 JSON 快照存储（原子 rename）。"""

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.dir = self.root / "ckpt"
        self.dir.mkdir(parents=True, exist_ok=True)

    def save(self, snap: Snapshot) -> Path:
        if snap.scope == "partition":
            name = f"p{snap.partition}-{snap.offset:012d}.json"
        else:
            group = next(iter(snap.groups))
            safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", group)
            name = f"g-{safe}-{snap.offset:012d}.json"
        path = self.dir / name
        tmp = self.dir / (name + ".tmp")
        tmp.write_text(snap.to_json(), encoding="utf-8")
        os.replace(tmp, path)
        return path

    def latest_partition_path(self, pid: int) -> Optional[Path]:
        best: Optional[tuple[int, Path]] = None
        for path in self.dir.glob(f"p{pid}-*.json"):
            m = _PART_CKPT_RE.match(path.name)
            if not m or int(m.group(1)) != pid:
                continue
            offset = int(m.group(2))
            if best is None or offset > best[0]:
                best = (offset, path)
        return best[1] if best else None

    def latest_partition(self, pid: int) -> Optional[tuple[Snapshot, Path]]:
        path = self.latest_partition_path(pid)
        if path is None:
            return None
        return Snapshot.from_json(path.read_text(encoding="utf-8")), path

    @staticmethod
    def file_bytes(path: str | Path) -> int:
        return Path(path).stat().st_size
