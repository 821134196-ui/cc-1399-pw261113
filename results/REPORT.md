# 按组增量分布式算子：恢复策略对比实验报告

> 生成时间：2026-12-05 19:05:51　|　Python 3.11.2（Linux-6.6.87.2-microsoft-standard-WSL2-x86_64-with-glibc2.36）　|　规模档位 `full`，seed=20261205

## 1. 结论速览

- **正确性（恢复策略范围）**：A 整分区迁移、B 按热组重建、C 混合策略在受害分区 P0 的 4 个组（g0, g1, g2, g3，含全部 3 个热组，合计 274,000 条事件、占全日志 88.2%）上，`SUM(amount)` 与 `COUNT(DISTINCT member)`（含完整引用计数表）与独立 oracle **逐组精确一致**：`all_primary_correct=True`。其余 8 个组位于 P1–P3、不在本次分区恢复范围内；它们的正确性由第 5 节迁移探针的**全集群 12 组终态校验**覆盖（`cluster_final_correct=True`）。
- **禁止的双算被证伪/规避**：D「快照 + 全量重放」负对照 correct=False（11 处不一致），其中 134,275 条历史事件被重复 apply；而正式迁移探针中旧端 apply 134,275 条、新端 apply 139,725 条，合计 274,000 == 分区事件总数 274,000，`apply_once_accounting_ok=True`，新端历史重放 = 0。
- **开销对比（本次单机测量）**：A 墙钟 0.836s、状态载荷 30.0 KB、重放 139,725 事件、扫描日志 8.18 MB；B 墙钟 1.694s、状态传输 0 B、重放 274,000 事件、扫描日志 16.69 MB；C 墙钟 2.425s、冷组状态 7.0 KB、重放 250,000 事件。

![恢复开销对比](recovery_cost.svg)

![分组规模倾斜](group_workload.svg)

## 2. 算子与协议设计

### 2.1 增量聚合（输入同时含新增与撤销）

- 事件 `Event(seq, group, op, amount, member)`，`op∈{a=新增, r=撤销}`，`seq` 为已确认日志的全局连续 offset。
- `SUM(amount)`：新增 `total += amount`，撤销 `total -= amount`（整数运算）。
- `COUNT(DISTINCT member)`：每组维护 `refs: member -> 活跃行数` 引用计数；新增 +1，撤销 −1，归零即移除。因此同一成员多行、撤销部分行都能得到正确去重数。
- 生成器保证每条撤销与一条新增行 1:1 配对且组内因果有序，任意 offset 截断重放均合法。

### 2.2 分布式分区与换进程

- `Partitioner` 用 blake2b-64 稳定哈希（不依赖 Python 随机化 `hash()`），分组键→分区跨进程一致；实验中 3 热组 + g3 显式钉选在受害分区 P0，制造热分区。
- `Cluster` 维护 `partition→worker` 路由与 `group→worker` 组级覆盖（热键可单独迁移）。
- 已确认输入写入**分段 JSONL 日志**（`log/seg-*.jsonl` + `meta.json`，commit 时 flush+fsync+原子 meta）；检查点原子写 `ckpt/p<pid>-<offset>.json`。
- “换工作进程”= 用同一 run 目录新建 `Worker`：A 加载检查点，B/C 重放日志；`python -m distagg.worker_cli` 可作为独立 OS 进程执行 setup/recover（见第 6 节）。

### 2.3 迁移不双算的 cut-over 协议

```
源端 fence(分区/组)  →  在 cut offset 物化 Snapshot（聚合状态，非重放）
目标端 restore_snapshot（历史聚合直接恢复，apply 计数为 0）
路由表切换  →  仅重放日志区间 (cut, head] 的增量，由新端应用一次
迁移记录追加 journal.jsonl（kind/scope/src/dst/cut_offset/groups）
```

被 fence 的旧端若收到迟到事件会抛 `PartitionFenced`，而不是再算一遍；检查点 offset 与日志 seq 严格衔接，保证迁移区间不重不漏。

### 2.4 丢失键状态只能靠已确认输入重建

B/C 路径不读取任何旧进程内存：新 Worker 的状态从零开始，唯一数据来源是 `EventLog` 中已 commit 的事件；检查点只是已确认输入在某 offset 的物化。未 commit 的事件对恢复进程不可见，需由上游在恢复后重新驱动（at-least-once 输入 + seq 界定区间）。

## 3. 实验 workload（规模不同的组）

| 组 | 档位 | 分区 | 事件数 | 新增 | 撤销 | 成员池(采样上限) | 组内倾斜α | 终态 DISTINCT(oracle) |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| g0 | hot | P0 | 120,000 | 93,600 | 26,400 | 30,000 | 1.7 | 912 |
| g1 | hot | P0 | 80,000 | 62,400 | 17,600 | 18,000 | 1.6 | 1,032 |
| g2 | hot | P0 | 50,000 | 39,000 | 11,000 | 10,000 | 1.5 | 1,109 |
| g3 | medium | P0 | 24,000 | 18,720 | 5,280 | 2,500 | 1.4 | 764 |
| g4 | medium | P1 | 16,000 | 12,480 | 3,520 | 1,500 | 1.3 | 705 |
| g5 | medium | P1 | 10,000 | 7,800 | 2,200 | 800 | 1.2 | 542 |
| g6 | cold | P2 | 4,000 | 3,120 | 880 | 300 | 1.2 | 230 |
| g7 | cold | P2 | 2,500 | 1,950 | 550 | 180 | 1.1 | 154 |
| g8 | cold | P2 | 1,500 | 1,170 | 330 | 100 | 1.1 | 88 |
| g9 | cold | P3 | 1,200 | 936 | 264 | 80 | 1.1 | 71 |
| g10 | cold | P3 | 800 | 624 | 176 | 50 | 1.0 | 48 |
| g11 | cold | P3 | 500 | 390 | 110 | 30 | 1.0 | 30 |

注：「成员池」是 Zipf 采样的键空间上限，「终态 DISTINCT」是全部新增/撤销落账后引用计数仍 >0 的成员数（即 `COUNT(DISTINCT)` 的真值）；强倾斜 α 与配对撤销使实际去重基数远小于池大小——这正是状态迁移成本与事件重放成本分化的来源。P0 的 g0–g3 是 A/B/C 的恢复范围（含全部热组）。

总事件 **310,500**；热组 g0/g1/g2 合计 250,000 条（占 80.5%），终态去重成员合计仅 3,053（事件/活跃条目 ≈ 82:1），因此「搬物化状态」与「重放事件日志」两个成本维度在热组上显著分化。

恢复情景：集群先处理到全局 seq `cut=170775`（55%），P0 最后一条事件 offset `cp=170774` 并落检查点；随后模拟 P0 属主进程被替换，各策略把状态恢复到日志 head `N=310500`。

## 4. 恢复开销对比

| 策略 | 正确 | 墙钟(s) | 状态载荷 | 检查点文件 | 日志扫描 | 扫描行数 | 重放事件 | apply 次数 | 载入ref条目 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| A 整分区迁移 | ✅ | 0.836 | 30.0 KB | 30.0 KB | 8.18 MB | 150,500 | 139,725 | 139,725 | 3,258 |
| B 按热组重建 | ✅ | 1.694 | 0 B | 0 B | 16.69 MB | 310,500 | 274,000 | 274,000 | 3,817 |
| C 混合 | ✅ | 2.425 | 7.0 KB | 30.0 KB | 24.88 MB | 461,000 | 250,000 | 250,000 | 764 |
| D 双算负对照 | ❌ | 1.786 | 30.0 KB | 30.0 KB | 16.69 MB | 310,500 | 274,000 | 274,000 | 3,258 |

说明：墙钟为单次端到端测量（含 JSON 解析/序列化与文件 IO，12 核容器、纯 Python 标准库）；`重放事件/apply 次数/字节数` 是与机器无关的确定性成本指标。A 的状态载荷是完整 P0 快照（主要是热组 refs）；B 状态传输为 0 但要把 P0 全部事件重放一遍；C 只把冷组小快照搬走，热组走日志重建。

### 4.1 逐组正确性（A/B/C 对 oracle）

A/B/C 的恢复对象是受害分区 P0 的 g0–g3；g4–g11 属于 P1–P3，标记 `—`（范围外，未由这三条恢复路径重建），其全量正确性见第 5 节探针。

| 组 | 档位 | 分区 | oracle SUM | oracle DISTINCT | A | B | C |
| --- | --- | --- | --- | --- | --- | --- | --- |
| g0 | hot | P0 | 1,720,111 | 912 | ✅ | ✅ | ✅ |
| g1 | hot | P0 | 1,143,126 | 1,032 | ✅ | ✅ | ✅ |
| g2 | hot | P0 | 711,719 | 1,109 | ✅ | ✅ | ✅ |
| g3 | medium | P0 | 344,031 | 764 | ✅ | ✅ | ✅ |
| g4 | medium | P1 | 227,471 | 705 | — | — | — |
| g5 | medium | P1 | 142,493 | 542 | — | — | — |
| g6 | cold | P2 | 57,056 | 230 | — | — | — |
| g7 | cold | P2 | 36,137 | 154 | — | — | — |
| g8 | cold | P2 | 21,438 | 88 | — | — | — |
| g9 | cold | P3 | 17,092 | 71 | — | — | — |
| g10 | cold | P3 | 11,467 | 48 | — | — | — |
| g11 | cold | P3 | 6,833 | 30 | — | — | — |

完整性校验不止于两个聚合值：对 P0 的 4 个组，`verify_states` 还逐成员比对了完整引用计数表 （`refs: member->count`），因此撤销导致的计数变化、引用归零删除都被覆盖；D 负对照的 11 处不一致即来自该级别的精细比对（SUM 翻倍 + distinct/refs 错位）。

## 5. 迁移不双算探针（基准规模）

| 检查项 | 结果 |
| --- | --- |
| cut seq / 检查点 offset | 170775 / 170774 |
| 旧端 w0 应用 P0 事件 | 134,275 |
| 新端 replica-0 应用 P0 事件（快照恢复不计 apply） | 139,725 |
| P0 事件总数（workload 规格） | 274,000 |
| 其中 seq<cut / seq≥cut | 134,275 / 139,725 |
| 新端历史重放条数 | 0 |
| apply-once 记账闭合 | ✅ |
| 检查点在 cp 处与 oracle 一致 | ✅ |
| 迁移后全集群（4 分区）终态正确 | ✅ |
| journal 迁移记录数 | 1 |

## 6. 复现方式

```bash
# 单元 / 性质测试（含真实子进程换进程测试）
python3 -m unittest discover -s tests -v

# 小规模快速基准（几千事件）
python3 -m distagg.benchmark --scale quick

# 主实验（约 31 万事件，产出 results/ 下 JSON/MD/SVG）
python3 -m distagg.benchmark --scale full

# 真实 OS 进程换 worker 的端到端演示（setup 进程 + 两个 recover 进程）
python3 scripts/demo_process_recovery.py
```

### 独立工作进程 CLI

```bash
python3 -m distagg.worker_cli generate --run-dir /tmp/da-demo --scale demo
python3 -m distagg.worker_cli setup   --run-dir /tmp/da-demo --cut-frac 0.55
python3 -m distagg.worker_cli recover  --run-dir /tmp/da-demo --strategy partition_migrate \
    --out /tmp/da-demo/recover-a.json
python3 -m distagg.worker_cli recover  --run-dir /tmp/da-demo --strategy hot_group_rebuild \
    --out /tmp/da-demo/recover-b.json
```

## 7. 分析：两种恢复方式的成本边界与选择规则

1. **整分区迁移（A）的成本随「物化状态体积」增长**：对去重聚合，状态体积≈活跃引用条目数及其 JSON 编码开销，与历史事件总量无关；恢复时只需解码快照 + 重放 checkpoint 后的增量。本次 cut 处 P0 快照为 30.0 KB、3,258 条 refs（Zipf 强倾斜叠加约 22% 配对撤销后，热组终态活跃成员仅 912, 1032, 1109，远小于 30k/18k/10k 的采样池上限），而 A 只需重放 139,725 条 cut 后增量。
2. **按热组重建（B）的成本随「已确认输入量」增长**：每条历史事件都要解析并执行一次 增量 apply（本次 274,000 条、扫描 16.69 MB）；优点是零状态传输、实现简单且天然满足「丢失状态只能靠已确认输入重建」，在日志可按组过滤/有组级索引时还可只扫热组段（本实验扫描器即带 group 过滤，但仍需读完所打开段的物理字节）。
3. **倾斜决定盈亏点**：本实验热组 250,000 事件对应终态 3,053 个活跃去重成员（约 82 事件/条目），B 的 apply 量（274,000）接近 A（139,725）的 2 倍，墙钟 1.694s vs A 0.836s；当「事件数 / 状态条目数」比值高（大量重复成员、撤销频繁）时 A 更优；若每个事件几乎引入新成员（状态条目≈事件数），搬快照反而更贵，B 更优。C 是该逐组决策规则的示例实现：P0 内非热组 g3 走检查点子集 + 增量（状态载荷仅 7.0 KB），热组走全量日志重建；当前 C 因两次顺序扫描而墙钟最高，生产实现可用组级日志索引/并行扫描消除重复 IO。
4. **正确性不是折中项**：A/B/C 在恢复范围内都与 oracle 完整一致；唯一错误来自违反 cut-over、对快照已含区间重复 apply 的 D——这正是题目要求「旧聚合与新聚合不能各算一遍」的原因：迁移必须移交物化状态并以 offset 精确衔接增量，而不是让新端把历史再聚合一次。

## 8. 交付文件

```
distagg/
  events.py      事件模型（新增/撤销）与紧凑序列化
  eventlog.py    分段已确认日志、seq offset、区间/分组扫描与 IO 计数
  state.py       GroupState（SUM + 引用计数 DISTINCT）与 Snapshot
  checkpoint.py  原子检查点存储
  partition.py   blake2b 稳定分区 + 显式钉选
  worker.py      Worker：增量 apply / fence / 检查点 / 恢复计数
  cluster.py     路由 + 分区/组迁移 cut-over 协议 + journal
  oracle.py      独立朴素参考实现与逐组校验
  workload.py    三档倾斜 workload 生成（因果合法撤销流）
  recover.py     A/B/C/D 四种恢复策略与度量
  benchmark.py   实验编排 + JSON + 本报告
  viz.py         纯标准库 SVG 图表（明暗双主题、悬停提示）
  worker_cli.py  独立 OS 进程入口（generate/setup/recover）
tests/           unittest 套件（聚合/日志/迁移/恢复/子进程 CLI/基准冒烟）
scripts/demo_process_recovery.py  真实多进程换 worker 演示
results/         benchmark_results.json、REPORT.md、两张 SVG、产物日志/检查点
```

