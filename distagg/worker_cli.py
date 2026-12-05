"""独立工作进程入口（可作为新 OS 进程运行，模拟“换工作进程”）。

子命令
------
``generate``  在 run 目录生成 workload 日志与 spec.json；
``setup``     旧 Worker 进程：处理日志到 cut，为受害分区写检查点；
``recover``   新 Worker 进程：按指定策略恢复并把摘要/计数写入 ``--out`` JSON。

示例见 README 与 scripts/demo_process_recovery.py。
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Optional

from .checkpoint import CheckpointStore
from .cluster import Cluster
from .eventlog import EventLog
from .oracle import build_oracle, verify_states
from .partition import Partitioner
from .recover import (
    recover_hybrid,
    recover_partition_migrate,
    rebuild_hot_groups_only,
    rebuild_partition_by_groups,
)
from .workload import default_spec, generate_workload, WorkloadSpec
from .worker import Worker


def _load_spec(run_dir: Path) -> WorkloadSpec:
    spec_path = run_dir / "spec.json"
    if spec_path.exists():
        return WorkloadSpec.load(spec_path)
    # 兼容：没有 spec 时用 full 档默认规格（分组键/分区映射仍需与日志一致，
    # 因此正常流程总是先 generate）。
    raise FileNotFoundError(f"missing {spec_path}; run 'generate' first")


def cmd_generate(args) -> int:
    spec = default_spec(args.scale, seed=args.seed if args.seed is not None else 20261205)
    run_dir = Path(args.run_dir)
    generate_workload(run_dir, spec)
    print(json.dumps({"ok": True, "run_dir": str(run_dir), "total_events": spec.total_events,
                      "scale": spec.scale}, ensure_ascii=False))
    return 0


def cmd_setup(args) -> int:
    run_dir = Path(args.run_dir)
    spec = _load_spec(run_dir)
    log = EventLog.open_reader(run_dir)
    ckpt = CheckpointStore(run_dir)
    n = log.next_seq
    if args.cut_seq is not None:
        cut = int(args.cut_seq)
    else:
        cut = int(n * args.cut_frac)
    cut = max(0, min(cut, n))

    partitioner = Partitioner(spec.num_partitions, spec.assignment)
    journal = run_dir / "journal-setup.jsonl"
    cluster = Cluster(log, partitioner, ckpt_store=ckpt, journal_path=journal)
    for p in range(spec.num_partitions):
        cluster.add_worker(Worker(f"w{p}"), partitions=[p])
    applied = cluster.ingest_range(0, cut)

    pid = spec.victim_partition
    src = cluster.workers[f"w{pid}"]
    snap = src.checkpoint_partition(pid)
    path = ckpt.save(snap)

    result = {
        "ok": True,
        "phase": "setup",
        "worker_pid": __import__("os").getpid(),
        "run_dir": str(run_dir),
        "head_seq": n,
        "cut_seq": cut,
        "victim_partition": pid,
        "checkpoint_offset": snap.offset,
        "checkpoint_path": str(path),
        "events_ingested": applied,
        "per_partition_applied": {
            str(p): cluster.workers[f"w{p}"].events_by_partition.get(p, 0)
            for p in range(spec.num_partitions)
        },
    }
    out = run_dir / "setup_result.json"
    out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(result, ensure_ascii=False))
    return 0


def cmd_recover(args) -> int:
    run_dir = Path(args.run_dir)
    spec = _load_spec(run_dir)
    log = EventLog.open_reader(run_dir)
    ckpt = CheckpointStore(run_dir)
    pid = spec.victim_partition
    pid_groups = spec.groups_of_partition(pid)
    hot = spec.hot_groups
    target = log.next_seq
    wid = args.worker_id or f"recover-{args.strategy}-{__import__('os').getpid()}"

    t0 = time.perf_counter()
    if args.strategy == "partition_migrate":
        outcome = recover_partition_migrate(log, ckpt, pid, pid_groups, hot, target, worker_id=wid)
        verify_groups = pid_groups
        oracle = build_oracle(log, target_seq=target, groups=pid_groups)
    elif args.strategy == "hot_group_rebuild":
        outcome = rebuild_partition_by_groups(log, pid, pid_groups, hot, target, worker_id=wid)
        verify_groups = pid_groups
        oracle = build_oracle(log, target_seq=target, groups=pid_groups)
    elif args.strategy == "hot_groups_only":
        outcome = rebuild_hot_groups_only(log, pid, hot, target, worker_id=wid)
        verify_groups = hot
        oracle = build_oracle(log, target_seq=target, groups=hot)
    elif args.strategy == "hybrid":
        outcome = recover_hybrid(log, ckpt, pid, pid_groups, hot, target, worker_id=wid)
        verify_groups = pid_groups
        oracle = build_oracle(log, target_seq=target, groups=pid_groups)
    else:
        raise SystemExit(f"unknown strategy {args.strategy!r}")
    wall = time.perf_counter() - t0

    mismatches = verify_states(
        outcome.worker.partition_groups(pid), oracle, groups=verify_groups
    )
    counts = outcome.counts()
    summary = {
        "ok": not mismatches,
        "phase": "recover",
        "worker_pid": __import__("os").getpid(),
        "worker_id": wid,
        "strategy": args.strategy,
        "run_dir": str(run_dir),
        "target_seq": target,
        "wall_seconds": round(wall, 4),
        "mismatches": mismatches,
        "counts": counts,
        "metrics": outcome.metrics.to_dict(),
    }
    text = json.dumps(summary, ensure_ascii=False, indent=2)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    print(text)
    return 0 if not mismatches else 2


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m distagg.worker_cli",
                                description="DistAgg 工作进程：generate/setup/recover")
    sub = p.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate")
    g.add_argument("--run-dir", required=True)
    g.add_argument("--scale", choices=["quick", "demo", "full"], default="demo")
    g.add_argument("--seed", type=int, default=None)
    g.set_defaults(func=cmd_generate)

    s = sub.add_parser("setup")
    s.add_argument("--run-dir", required=True)
    s.add_argument("--cut-frac", type=float, default=0.55)
    s.add_argument("--cut-seq", type=int, default=None)
    s.set_defaults(func=cmd_setup)

    r = sub.add_parser("recover")
    r.add_argument("--run-dir", required=True)
    r.add_argument("--strategy", required=True,
                   choices=["partition_migrate", "hot_group_rebuild", "hybrid", "hot_groups_only"])
    r.add_argument("--worker-id", default=None)
    r.add_argument("--out", default=None)
    r.set_defaults(func=cmd_recover)
    return p


def main(argv: Optional[list[str]] = None) -> int:
    args = build_parser().parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
