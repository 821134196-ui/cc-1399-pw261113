"""按组增量计算的分布式算子（DistAgg）。

输入是带序号的变更事件流，事件有两种操作：

* ``a`` (ADD)     —— 新增一行（贡献一个 ``amount`` 求和值和一个 ``member`` 去重成员）
* ``r`` (RETRACT) —— 撤销一行（语义上是同一行的负记录）

每个分组键（group）上维护两个增量聚合：

* ``SUM(amount)``：新增加、撤销减（整数，避免浮点误差）；
* ``COUNT(DISTINCT member)``：每个成员维护“当前活跃行数”引用计数，
  计数归零才从集合中移除，从而正确处理同一成员多行 / 撤销。

所有恢复路径只允许读取**已确认**（durably committed）的输入日志；
检查点只是已确认输入在某个 offset 上的物化结果。
"""

__version__ = "1.0.0"

from .events import ADD, RETRACT, Event
from .eventlog import EventLog, Scanner, ScanStats
from .state import GroupState, Snapshot
from .checkpoint import CheckpointStore
from .partition import Partitioner, stable_hash64
from .worker import Worker, PartitionFenced, NoOwnerError
from .cluster import Cluster, MigrationRecord, MigrationHandoff
from .oracle import Oracle, verify_states
from .workload import GroupSpec, WorkloadSpec, default_spec, generate_workload
from .recover import (
    RecoveryMetrics,
    RecoveryOutcome,
    recover_partition_migrate,
    rebuild_partition_by_groups,
    recover_hybrid,
    recover_naive_double,
    run_all_strategies,
)

__all__ = [
    "__version__",
    "ADD",
    "RETRACT",
    "Event",
    "EventLog",
    "Scanner",
    "ScanStats",
    "GroupState",
    "Snapshot",
    "CheckpointStore",
    "Partitioner",
    "stable_hash64",
    "Worker",
    "PartitionFenced",
    "NoOwnerError",
    "Cluster",
    "MigrationRecord",
    "MigrationHandoff",
    "Oracle",
    "verify_states",
    "GroupSpec",
    "WorkloadSpec",
    "default_spec",
    "generate_workload",
    "RecoveryMetrics",
    "RecoveryOutcome",
    "recover_partition_migrate",
    "rebuild_partition_by_groups",
    "recover_hybrid",
    "recover_naive_double",
    "run_all_strategies",
]
