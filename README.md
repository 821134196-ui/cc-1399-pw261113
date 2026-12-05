# DistAgg：按组增量计算的分布式算子

一个纯 Python 标准库实现的**按分组增量聚合**分布式算子，面向「输入同时有新增与撤销、
工作进程可被替换、状态可由已确认输入重放重建」的场景，并在规模悬殊的分组上
量化对比两种恢复路线：

- **A. 迁移整个分区**：移交分区物化聚合快照 + 只重放 checkpoint 之后的增量；
- **B. 按热组重建**：不搬状态，新进程仅靠已确认输入日志按组重放（热组成本单列）；
- 另含 **C. 混合策略**（热组重放 + 冷组快照）与 **D. 错误双算负对照**。

`SUM(amount)` 与 `COUNT(DISTINCT member)` 两个聚合都支持撤销流；
A/B/C 三条恢复路径在受害分区 P0 的 4 个组（含全部 3 个热组，占 88.2% 事件）上
与独立 oracle 逐组（含完整引用计数表）精确一致，在线迁移探针另覆盖全集群 12 组；
23 个 unittest 全绿，并包含真实 OS 子进程换 worker 的端到端测试。

## 1. 需求与实现对应

| 任务要求 | 实现位置 / 机制 |
| --- | --- |
| 按组增量计算 | `distagg/state.py::GroupState`：每条事件 O(1) 增量 apply |
| 输入既有新增也有撤销 | `distagg/events.py`（`a`/`r`）、`workload.py` 生成 1:1 配对且因果有序的撤销流 |
| 求和 | `GroupState.total`：新增加、撤销减（整数，无浮点误差） |
| 去重数量 | `GroupState.refs`：成员→活跃行数引用计数，归零才移出集合 |
| 分布式（多工作进程/分区） | `partition.py` blake2b-64 稳定哈希分区（跨进程一致）+ `cluster.py` 路由（分区路由 + 组级覆盖） |
| 支持换工作进程 | 日志/检查点全部文件-backed；`Worker` 可在新进程中重建；`worker_cli.py` 可作为独立 OS 进程运行 |
| 数据重放 | `eventlog.py` 分段 JSONL 日志、全局连续 seq、`[from,to)` 区间与 group 过滤扫描、IO 计数 |
| 跨组/跨进程迁移时旧聚合与新聚合不能各算一遍 | `cluster.py::migrate_partition/migrate_group` cut-over 协议：fence 源端 → 物化快照 → 目标端恢复（历史 apply=0）→ 只重放 `(cut,head]`；迁移写 `journal.jsonl`；测试用 apply 计数证明每条事件恰好一次 |
| 丢失的键状态只能靠已确认输入重建 | `recover.py` 的 B/C 路径只读 `EventLog`（commit+fsync 后才可见）；检查点只是已确认输入在某 offset 的物化；无检查点时 B 仍可完整恢复 |
| 规模不同的组 + 求和/去重 | `workload.py` 三档 12 组（3 热 / 3 中 / 6 冷），事件量与成员池差两个数量级 |
| 比较迁移整分区 vs 按热组重建的开销与正确性 | `benchmark.py` 产出 `results/REPORT.md`、`benchmark_results.json`、两张 SVG；`scripts/demo_process_recovery.py` 真实多进程复现 |

## 2. 架构与数据流

```
上游(确定性生成器)                协调器 Cluster
  │  append+commit                 │  路由: group ──partitioner──> partition ──owner──> Worker
  ▼                                ▼
<run>/log/seg-*.jsonl  ◄──── scan(seq 区间, group 过滤)
  + meta.json (next_seq)          Worker.states[pid][group] = GroupState
<run>/ckpt/p<pid>-<offset>.json     ├─ total: SUM
<run>/journal.jsonl                 └─ refs: member -> 引用计数 (DISTINCT)
```

**事件**：`Event(seq, group, op, amount, member, ts)`。`seq` 是已确认日志的全局
连续 offset，与日志行位置一一对应，因此检查点 offset 能精确界定
「快照已包含到哪一条」，重放区间不重不漏。

**迁移 cut-over（不双算的关键）**：

```
1. fence 源端范围（分区或单个热组）——迟到事件抛 PartitionFenced，旧聚合不再被写
2. 源端在 cut offset 序列化 Snapshot（已是聚合结果，不是事件重放）
3. 目标 Worker.restore_snapshot(snapshot) —— 历史聚合直接恢复，apply 计数不增加
4. 路由表切换到目标端；之后只扫描并 apply 日志区间 (cut, head]
5. MigrationRecord 追加持久化 journal（kind/scope/src/dst/cut_offset/groups）
```

对照之下，D 策略「加载快照后又从 seq=0 全量重放」会把快照已含的历史事件再 apply
一次：求和直接翻倍、引用计数错位，实验中 12 个组全部报不一致——这从反面证明了
offset 衔接的必要性。

**恢复策略**：

- `partition_migrate`（A）：`CheckpointStore.latest_partition` → 恢复完整 P0 快照 →
  重放 `(cp, N)` 且过滤 P0 分组。成本 ∝ 快照状态体积（主要是热组 refs 条目）+ 增量。
- `hot_group_rebuild`（B）：新 Worker，一次带 group 过滤的顺序扫描 `[0,N)`，
  按组重建全部键状态；热组事件成本在 metrics 中单列。状态传输为 0。
- `hybrid_hot_replay_cold_snapshot`（C）：热组走 B 的全量日志重建；
  冷组只恢复检查点中的子集 + 冷组增量。对应「逐组比较快照字节 vs 重放成本」的选择规则。
- `naive_restore_then_full_replay`（D）：负对照，预期不正确。

**度量口径**（`RecoveryMetrics`）：墙钟秒、状态载荷字节（快照 JSON 编码）、
检查点文件物理字节、日志扫描字节、扫描行数/命中行数/打开段数、重放事件数、
`GroupState.apply` 次数、载入 ref 条目数、按组事件数与最终值，以及对 oracle 的
不匹配列表。确定性计数器（事件/字节/apply）与机器无关，墙钟仅作参考。

## 3. 快速开始

要求 Python 3.11+（仅标准库）。在仓库根目录 `/workspace` 下执行：

```bash
# 全部 23 个测试（聚合语义、日志分段、迁移 apply-once、四种恢复、子进程 CLI、基准冒烟）
python3 -m unittest discover -s tests -v

# 小规模基准（约 7k 事件，秒级）
python3 -m distagg.benchmark --scale quick

# 主实验（约 31 万事件，产出 results/ 下报告与图）
python3 -m distagg.benchmark --scale full

# 真实 OS 进程换 worker 演示（generate/setup/recover 各为独立进程）
python3 scripts/demo_process_recovery.py
```

常用参数：`--scale {quick,demo,full}`、`--run-dir`、`--report-dir`、`--seed`、
`--cut-frac 0.55`、`--no-charts`。

### 独立工作进程 CLI

```bash
python3 -m distagg.worker_cli generate --run-dir /tmp/da --scale demo
python3 -m distagg.worker_cli setup     --run-dir /tmp/da --cut-frac 0.55
python3 -m distagg.worker_cli recover  --run-dir /tmp/da \
    --strategy partition_migrate --out /tmp/da/a.json
python3 -m distagg.worker_cli recover  --run-dir /tmp/da \
    --strategy hot_group_rebuild --out /tmp/da/b.json
```

`recover` 进程内部会用独立 Oracle 自检，退出码 0 表示全部校验通过；
`scripts/demo_process_recovery.py` 还会由驱动进程再次交叉核对子进程写出的计数。

## 4. 实验结果

主实验产物：

- `results/REPORT.md` —— 完整中文报告（ workload 表、开销表、逐组正确性表、
  迁移探针记账、分析与复现命令）；
- `results/benchmark_results.json` —— 全部机器可读指标；
- `results/recovery_cost.svg` —— 四策略 × 四成本维度 2×2 面板（明暗双主题、悬停明细）；
- `results/group_workload.svg` —— 12 组规模倾斜条形图；
- `results/process_demo.json` + `results/process-demo/` —— 真实多进程演示的汇总与各进程输出；
- `results/artifacts/full/` —— 主实验的分段日志、检查点、迁移 journal（可重建，已 gitignore）。

`results/REPORT.md` 第 3–7 节由 `distagg.benchmark` 每次运行自动重新生成
（含完整 workload 表、逐组正确性表与分析）。以下为 2026-12-05 固定 seed 运行的实测值；
事件数/字节/apply 计数为确定性指标，墙钟随机器波动。

### 主实验 `full`：310,500 事件，受害分区 P0（g0–g3 共 274,000 事件），cut=170,775 / cp=170,774

| 策略 | 正确性 | 墙钟 | 状态载荷 | 日志扫描 | 重放事件 = apply 次数 | 载入 ref 条目 |
| --- | --- | --- | --- | --- | --- | --- |
| **A 整分区迁移** | ✅ 4/4 组 | 0.836s | **30.0 KB** | 8.18 MB | **139,725**（仅 cut 后增量） | 3,258 |
| **B 按热组重建** | ✅ 4/4 组 | 1.694s | **0 B** | 16.69 MB | 274,000（P0 全历史） | 3,817 |
| C 混合（热组重放 + g3 冷快照） | ✅ 4/4 组 | 2.425s | 7.0 KB 冷子集 | 24.88 MB（两次扫描合计） | 250,000（热组全量） | 764 |
| D 快照 + 全量重放（负对照） | ❌ 11 处不一致 | 1.786s | 30.0 KB | 16.69 MB | 274,000（含 134,275 条重复） | 3,258 |

迁移不双算探针：旧端 w0 apply P0 前缀 **134,275** 条 + 新端 replica-0 apply 尾部
**139,725** 条 = P0 总数 **274,000**（记账闭合）；新端快照恢复的 apply 计数为 0、
历史重放 0 条；检查点在 cp 处与 oracle 一致；迁移后 4 分区 **全部 12 组**终态与
oracle 精确一致；journal 落盘 1 条迁移记录。D 则把快照已含的 134,275 条历史再 apply
一次，g3 的 SUM 恰好翻倍（688,062 vs 344,031），从反面验证 cut-over 衔接的必要性。

### 真实 OS 进程演示 `demo`：31,050 事件，generate/setup/recover 为独立进程

`python3 scripts/demo_process_recovery.py` 最近一次运行中三个 recover 分别是
PID 611/612/613 的独立 Python 进程，进程内 oracle 自检与驱动进程二次交叉核对均通过
（`results/process_demo.json` `"ok": true`）：

| 子进程策略 | 墙钟 | 重放事件 | 状态载荷 | 日志扫描 | 自检 + 驱动交叉核对 |
| --- | --- | --- | --- | --- | --- |
| A 整分区迁移（PID 611） | 0.133s | 13,973 | 6.4 KB | 755.5 KB | ✅ / ✅ |
| B 按热组重建（PID 612） | 0.244s | 27,400 | 0 B | 1.61 MB | ✅ / ✅ |
| C 混合（PID 613） | 0.377s | 25,000 | 1.1 KB | 2.35 MB | ✅ / ✅ |

### 结论

1. **正确性**：A/B/C 在恢复范围内（P0 的 g0–g3，含 g0/g1/g2 三个热组）的 SUM、
   DISTINCT 与完整 refs 表和独立 oracle 逐成员一致；在线迁移路径进一步覆盖全部 12 组。
2. **不双算可证明**：cut-over 协议下每条 P0 事件恰好被一个 Worker apply 一次
   （apply 计数器 + 区间划分双重记账），快照恢复不计 apply；错误的 D 路径实测出错。
3. **开销权衡由两条成本轴决定**：A 的成本随**物化状态体积**增长（本次 cut 快照仅
   30 KB / 3,258 refs——强 Zipf α=1.5–1.7 加 22% 配对撤销后，热组终态活跃成员只有
   912/1,032/1,109，远小于 30k/18k/10k 的采样池），只重放 51% 的 P0 事件；
   B 零状态传输但要重放 P0 全历史（apply 量约 2 倍、日志字节约 2 倍）。
   热组「250,000 事件 / 3,053 活跃条目 ≈ 82:1」的高重复比使 A 在本 workload 下
   明显更省；反之当事件几乎都引入新成员时 B 更优——C 就是按组比较
   `快照字节` 与 `重放成本` 的逐组选择示例（当前 C 因两次无索引顺序扫描而墙钟最高，
   报告第 7 节给出了生产化改进方向）。

## 5. 测试覆盖

```
tests/test_aggregation.py     SUM/引用计数 DISTINCT/撤销、克隆独立性、30 组随机配对流对 oracle
tests/test_eventlog.py        段滚动、seq 连续、区间/分组扫描计数、跨 reader 重开可见
tests/test_migration.py       基准规模分区迁移 apply-once、热组级迁移、手工精确 cut 划分
tests/test_recovery.py        A/B/C 正确、D 负对照、成本形状、无检查点重建、重复恢复稳定
tests/test_process_cli.py     真实 subprocess 跑 generate→setup→recover×4 并交叉核对
tests/test_benchmark_smoke.py quick 档完整基准管线 + JSON/MD/SVG 产物校验
```

## 6. 设计边界与说明

- 为聚焦算子与恢复语义，集群是**单进程内的多 Worker 模型 + 文件共享持久化**；
  换进程的真实性由 `worker_cli` 子进程链路与测试保证。生产化时只需把
  `EventLog`/`CheckpointStore` 换成 Kafka/对象存储等实现，`Worker`/协议不变。
- 聚合值使用整数；若需要浮点求和可把 `GroupState.total` 换成定点数或累加器，
  重放与迁移协议不受影响。
- 输入侧的 at-least-once 重投由连续 seq + cut 区间界定；当前迁移协议保证
  被迁范围在一次 cut-over 中不重不漏；若上游重复投递同一 seq，可在 apply 前
  按 `(group, seq)` 去重（状态里已保留 `last_seq` 可扩展为去重窗口）。
- 图表为手写 SVG，配色取自 dataviz 技能的已校验参考调色板（三个分类色在
  明/暗模式均通过 CVD 与正常视觉区分度校验；D 使用中性灰 + 纹理 + ✗ 二级编码）。
