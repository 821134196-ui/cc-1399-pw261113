#!/usr/bin/env python3
"""真实 OS 进程级别的“换工作进程 + 数据重放”端到端演示。

流程（每一步都是独立 Python 进程，只通过 run 目录里的文件通信）：

1. `worker_cli generate`  —— 生成约 3 万条倾斜 workload（已确认分段日志）；
2. `worker_cli setup`     —— 旧 Worker 进程处理到 55%，为 P0 写检查点后退出
                             （进程结束 = 工作进程被替换前的旧进程死亡）；
3. `worker_cli recover` ×3 —— 三个**全新进程**分别用
   A 整分区迁移 / B 按热组重建 / C 混合 恢复，并各自对照 oracle 自检；
4. 本驱动进程再用独立 Oracle 读取日志，交叉核对三个子进程写出的计数。

产物：``results/process-demo/``（日志、检查点、各进程 JSON 输出）
与 ``results/process_demo.json``（汇总）。

运行：``python3 scripts/demo_process_recovery.py``
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from distagg.eventlog import EventLog  # noqa: E402
from distagg.oracle import Oracle  # noqa: E402
from distagg.workload import WorkloadSpec  # noqa: E402

RUN_DIR = REPO_ROOT / "results" / "process-demo"
OUT_JSON = REPO_ROOT / "results" / "process_demo.json"

STRATEGIES = [
    ("partition_migrate", "A 整分区迁移"),
    ("hot_group_rebuild", "B 按热组重建"),
    ("hybrid", "C 混合策略"),
]


def run_cli(*args: str, timeout: int = 600) -> subprocess.CompletedProcess:
    cmd = [sys.executable, "-m", "distagg.worker_cli", *args]
    print(f"$ {' '.join(cmd[1:])}")
    proc = subprocess.run(
        cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=timeout
    )
    if proc.returncode != 0:
        print("STDOUT:\n", proc.stdout[-4000:])
        print("STDERR:\n", proc.stderr[-4000:])
        raise SystemExit(f"CLI failed ({proc.returncode}): {args}")
    return proc


def main() -> int:
    import shutil

    if RUN_DIR.exists():
        shutil.rmtree(RUN_DIR)
    RUN_DIR.mkdir(parents=True, exist_ok=True)

    t_all = time.perf_counter()
    run_cli("generate", "--run-dir", str(RUN_DIR), "--scale", "demo")
    run_cli("setup", "--run-dir", str(RUN_DIR), "--cut-frac", "0.55")
    setup = json.loads((RUN_DIR / "setup_result.json").read_text(encoding="utf-8"))
    print(f"[setup] head={setup['head_seq']} cut={setup['cut_seq']} "
          f"cp_offset={setup['checkpoint_offset']} pid={setup['victim_partition']}")

    spec = WorkloadSpec.load(RUN_DIR / "spec.json")
    log = EventLog.open_reader(RUN_DIR)
    oracle = Oracle().apply_scan(log.scan())
    pid = spec.victim_partition
    pid_groups = spec.groups_of_partition(pid)

    runs = []
    all_ok = True
    for sid, label in STRATEGIES:
        out_path = RUN_DIR / f"recover-{sid}.json"
        t0 = time.perf_counter()
        proc = run_cli("recover", "--run-dir", str(RUN_DIR),
                       "--strategy", sid, "--out", str(out_path))
        cli_wall = time.perf_counter() - t0
        summary = json.loads(out_path.read_text(encoding="utf-8"))

        # 驱动进程独立交叉核对子进程写出的计数
        cross_mismatches = []
        for g in pid_groups:
            got = summary["counts"].get(g, {})
            exp_sum = oracle.sums.get(g, 0)
            exp_dist = len(oracle.refs.get(g, {}))
            if got.get("sum") != exp_sum or got.get("distinct") != exp_dist:
                cross_mismatches.append(
                    f"{g}: subprocess={got} oracle=sum {exp_sum} distinct {exp_dist}"
                )
        ok = summary["ok"] and not cross_mismatches
        all_ok = all_ok and ok
        m = summary["metrics"]
        runs.append({
            "strategy": sid,
            "label": label,
            "cli_pid": summary["worker_pid"],
            "cli_self_correct": summary["ok"],
            "driver_cross_check_ok": not cross_mismatches,
            "cross_mismatches": cross_mismatches,
            "wall_seconds": m["wall_seconds"],
            "events_replayed": m["events_replayed"],
            "state_bytes_loaded": m["state_bytes_loaded"],
            "log_bytes_read": m["log_bytes_read"],
            "apply_calls": m["apply_calls"],
            "counts": summary["counts"],
        })
        print(
            f"[recover] {label:<14} pid={summary['worker_pid']} correct={ok} "
            f"wall={m['wall_seconds']:.3f}s replayed={m['events_replayed']:,} "
            f"state={m['state_bytes_loaded']/1024:.1f}KB log={m['log_bytes_read']/1024:.1f}KB"
        )
        if cross_mismatches:
            print("  CROSS MISMATCH:", cross_mismatches)

    result = {
        "ok": all_ok,
        "run_dir": str(RUN_DIR),
        "head_seq": log.next_seq,
        "setup": setup,
        "runs": runs,
        "driver_wall_seconds": round(time.perf_counter() - t_all, 3),
    }
    OUT_JSON.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\n[demo] all process recoveries correct: {all_ok}")
    print(f"[demo] summary -> {OUT_JSON}")
    return 0 if all_ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
