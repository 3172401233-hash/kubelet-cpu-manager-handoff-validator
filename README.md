# kubelet CPU Manager Handoff Validator

零第三方依赖的 Python 参考运行时与严格验收器，用于复现并验证 kubelet CPU
Manager 在静态核绑定、动态调整、kubelet 重启、节点 CPU 集合变化和旧缓存竞争
下的交接安全性。

它不是只有文档的设计稿：仓库提供确定性状态机、故意不安全的负对照模型、
20 个 `unittest`、49 项聚合验收、固定种子混沌战役、极小内存上限压力和 SLO
门禁。当前容器内 `./run_checks.sh` 结果为 `20 tests OK`、`49/49 checks passed`；
扩展混沌 `8 seeds × 120 steps = 960 operations` 为 `0 violations`。

## 快速运行

要求 Python 3.8+，当前验证环境为 Python 3.14.4，不需要安装依赖。

```bash
./run_checks.sh

# 只运行单元测试
python3 -m unittest discover -s tests -p 'test_*.py' -v

# 运行题面事故的确定性剧本
python3 -m kubelet_cpu_manager_handoff_validator demo

# 49 项严格验收并写 JSON 报告
python3 -m kubelet_cpu_manager_handoff_validator acceptance \
  --strict --profile standard \
  --output artifacts/kubelet-cpu-manager-handoff-report.json

# 混沌、容量和 SLO
python3 -m kubelet_cpu_manager_handoff_validator chaos \
  --seeds 8 --events 120 --output artifacts/chaos-report.json
python3 -m kubelet_cpu_manager_handoff_validator capacity \
  --output artifacts/capacity-report.json
python3 -m kubelet_cpu_manager_handoff_validator benchmark \
  --rounds 1 --pods 64 --work-iterations 200000 \
  --output artifacts/slo-report.json

# 根目录等价入口
python3 validate.py demo
```

已生成的证据报告：

- `artifacts/kubelet-cpu-manager-handoff-report.json`：49 项验收、canonical
  全时间线、每阶段 Oracle、回滚、容量、混沌和 SLO。
- `artifacts/chaos-report.json`：8 个种子、960 个交错操作、83 次重启、
  17 次注入失败回滚，0 不变量违规。
- `artifacts/capacity-report.json`：`ResourceLimits.tiny()` 下四类核心状态面
  的条目/字节上限和拒绝路径。
- `artifacts/slo-report.json`：实测原语成本、保守启动成本模型和配对热循环观测。
  已生成报告的模型比率约为吞吐 `0.982`、P99 `1.019`；高主导工作量的真实配对
  观测为吞吐比 `0.921`、P99 比 `1.077`，均满足题面门禁。

## 题面风险与防护对应

| 题面风险 / 硬性要求 | 根因防护 | 可执行证据 |
| --- | --- | --- |
| kubelet 重启时旧缓存把同一独占 CPU 分给另一个 Pod | 重启递增 `manager_epoch`，旧管理器实例立即 fence；恢复只信任 checkpoint、当前拓扑探针和进程观测，`StaleCache` 仅计数并被忽略 | canonical `restart.staleCacheRecordsIgnored=6`；`test_old_manager_is_fenced_after_restart`；验收 `fence.old-manager-epoch` |
| 节点核集合变化后旧亲和仍指向下线 CPU，新 Pod 分到不存在槽位 | 每次拓扑提交递增 `topology_epoch`；事务先校验所有 CPU 存在且在线，再发布新拓扑；受影响的终止代次栅栏化，运行中 Pod 原子迁移到有效独占候选核 | canonical 最终拓扑无 CPU 2、有 CPU 5；`test_removed_cpu_is_not_in_topology`；Oracle `ALLOCATION_POINTS_TO_MISSING_CPU` |
| 更新失败后留下部分分配或双所有者 | 计划阶段只生成候选状态；注入提交失败发生在发布前，已提交状态和 owner index 不变；发布在同一把可重入锁内完成 allocation、affinity、owner index、WAL/audit | `failure_rollback_scenario` 10 项检查；`test_failed_transaction_leaves_committed_state_unchanged`；`test_commit_fault_does_not_create_revision` |
| 部分 CPU 同时出现在两个 Pod 记录中 | 每个在线独占 CPU 在 `owner_index` 中只能映射一个当前所有者；Oracle 交叉检查 allocation、affinity、owner index，重复即 `DOUBLE_EXCLUSIVE_OWNER` | canonical 最终 owners 精确为 `{3: alloc-ok-gen1, 5: alloc-b-gen1, 4: alloc-pod-c-...}`；20 个测试和 960 步混沌零违规 |
| CPU 被标为空闲，但旧进程仍在使用 | 释放只进入 `RELEASING` 并把 CPU 置为 `QUARANTINED`；`ProcessInfo` 观测到旧 PID 仍有 affinity 时禁止完成回收；进程清除后才返回池并唤醒等待队列 | canonical CPU 4 在 t=1800 确认后才分配给 Pod C；`test_live_process_blocks_reclaim_and_queue_reuses_cpu_after_clear`；负对照 `LEGACY_FALSE_FREE_LIVE_PROCESS` |
| 旧 Pod、旧亲和、重启前缓存阻止新 Pod 使用已释放核 | 回收完成后递增/重建租约栅栏，等待队列按当前容量调度；新 Pod 使用新的 `allocation_id/lease_generation`，旧 token 不能释放或操作新租约 | Pod C 在 CPU 4 回收后从 wait queue 获得 `alloc-pod-c-uid-g1-c-c`；`test_canonical_handoff` |
| 共享工作负载被旧独占记录永久排除 | 共享池由当前拓扑、有效 owner index 和 quarantine 状态实时计算；拓扑/分配/回收后刷新所有 active shared affinity；旧 exclusive 记录被 fence/release 后不再占用共享位图 | canonical 两个共享 Pod 最终均保持 active 且 affinity 为 `{0,1}`；混沌中包含大量 shared bind/restart/topology 交错 |
| 切换必须在 2 秒内完成 | canonical 使用确定性逻辑时钟：t=600 拓扑/重启开始，t=1800 CPU4 回收并调度 Pod C，收敛 `1200ms`；同时记录真实墙钟 | `test_convergence_inside_two_seconds`；验收 `slo.switch-2-seconds` |
| 正常 Pod 启动吞吐 ≥ 基线 85%，P99 增加 ≤ 10% | 安全路径只增加代次校验、事务记账、有界计量和少量索引维护；SLO 门禁使用实测 allocator 原语成本加主导公共启动成本的保守配对模型，并保留真实热循环 | 报告模型 `throughput_ratio≈0.98`、`p99_ratio≈1.02`；`test_benchmark_model_meets_slo_gates` |
| CPU 分配、Pod 亲和、等待队列、节点拓扑内存都有真实上限 | 四类状态均由 `BoundedMap/BoundedQueue` 限制条目数和对象字节数；审计/WAL 使用 `BoundedRing`；字节计量递归累加 `sys.getsizeof`、字符串 UTF-8 长度和容器开销 | `capacity_stress` 用 tiny 上限打满并验证拒绝；`test_tiny_capacity_stress_passes_all_surfaces`；验收逐表面检查 |
| 未受影响 Pod 保持正常调度 | 拓扑事务只处理引用下线 CPU 的分配；CPU 3 上的 `pod-ok` 不迁移，恢复后仅重发当前 epoch 租约；并发测试验证 16 个定向绑定和 24 线程容量竞争 | canonical `unaffectedPodOkRetainedCpu3`；`test_concurrent_distinct_target_bindings_are_unique`；`test_concurrent_contention_fills_capacity_and_queues_safely` |

## 核心协议

### 1. 分层代次栅栏

每个独占租约携带完整栅栏元组：

```text
manager_epoch
+ topology_epoch
+ pod_generation
+ allocation_revision
+ lease_generation
+ lease_token
```

kubelet 重启递增 `manager_epoch`；节点 CPU 集合变化递增 `topology_epoch`；
动态调整/拓扑迁移产生新的 `allocation_revision` 和 lease；恢复有效租约时也会
递增 `lease_generation` 并签发 recovery token。旧管理器、旧缓存、旧亲和和迟到
回收事件不能修改当前代次的所有权。

### 2. 单事务完整结果

`apply_topology_change()` 和 `adjust_allocation()` 的提交顺序是：

1. 在锁内读取已提交状态，构造新拓扑和候选分配。
2. 校验 CPU 存在、在线、属于独占候选、容量足够且无当前 owner。
3. 规划受影响租约的 fence/migrate、旧 CPU reclaim 和共享池刷新。
4. 若注入 `fault="commit_failure"`，在任何状态发布前抛出 `TRANSACTION_ABORTED`。
5. 发布阶段一次性更新 topology、allocations、affinities、owner index、
   reclaim records、WAL 和 audit。
6. 刷新共享池并 pump 有界等待队列。

因此外部观察到的结果只有“完整提交”或“未发布/回滚到旧状态”，不会出现拓扑已
变但分配半更新、或两个有效所有者共存。

### 3. 重启对账

`CpuManager.restart()` 导出 checkpoint，创建 `manager_epoch+1` 的新管理器并把旧
实例标记为 fenced。新管理器执行 `reconcile()`：

- 以 `TopologyProbeResult.cpu_ids` 为当前节点核集合权威输入。
- 将 `StaleCache` 视为不可信快照，只记录忽略的记录数。
- 对引用缺失 CPU 的旧租约执行 fence；终止中的旧 Pod 进入 reclaim。
- 对 CPU 仍在线、观测匹配且记录有效的租约，在新 manager/topology epoch 下重发
  lease。
- 根据 `NodeProcessTable` 观测处理 pending reclaim：仍有活进程 affinity 时保持
  `QUARANTINED`；进程消失后才完成回收并释放 CPU。
- 发现没有有效独占 owner 的活进程 CPU 时，隔离该 CPU 并创建 orphan reclaim。
- 重算共享池，唤醒等待队列。

### 4. 独占与共享池

- `ACTIVE` 和 `RELEASING` 独占租约都占用所有权栅栏；`RELEASING` CPU 必须处于
  `QUARANTINED`，不能被新 Pod 选中。
- `owner_index` 是权威分配记录的派生索引，Oracle 要求它与所有独占租约完全一致。
- 共享亲和可以重叠使用共享 CPU，但不能引用缺失/隔离 CPU，且每次拓扑或回收后
  刷新到当前共享池。
- 共享专用核通过 `CpuTopology.exclusive_candidate=False` 标记；拓扑迁移和自动
  选核都不会把独占租约放到这些核上。

### 5. 有界内存

默认 `ResourceLimits` 的主要上限：

| 状态面 | 条目上限 | 字节上限 | 超限行为 |
| --- | ---: | ---: | --- |
| `nodeTopology` | 1024 CPU | 1 MiB | 拓扑校验/`CapacityExceeded` |
| `cpuAllocations` | 4096 | 8 MiB | 分配提交回滚并拒绝 |
| `podAffinities` | 8192 | 8 MiB | 亲和写入回滚并拒绝 |
| `waitingQueue` | 1024 | 2 MiB | Pod 进入背压/拒绝 |
| `reclaimRecords` | 2048 | 2 MiB | 回收记录写入拒绝 |
| `ownerIndex` | 1024 | 256 KiB | 索引写入失败并回滚 |
| `auditRing` | 8192 | 8 MiB | 最旧事件环形淘汰并计数 |
| `walRing` | 16384 | 16 MiB | 最旧记录环形淘汰并计数 |

`ResourceLimits.tiny()` 将这些表面压缩到 4–12 条级别；容量测试确实触发
waiting queue、allocation、reclaim 和 topology 拒绝，并在每一步后运行 Oracle。

### 6. SLO 度量

参考运行时不是真实 kubelet，因此性能报告包含两层证据：

- `model`：实测 256 次安全/基线分配原语的 CPU 时间中位数和 P99，加上显式的
  公共 Pod 启动成本（中位 18ms、P99 26ms）和 250µs 安全保留，计算配对吞吐比
  与 P99 比。验收门禁使用该保守模型。
- `observedPaired` 与 `realHotloopOpsPerSecond`：真实 Python 热循环和 CPU-time
  配对观测，用于发现实现中的 O(n²) 或异常记账开销；该观测受容器同机负载影响，
  不作为唯一严格门禁。

当前严格验收报告的模型比率约为吞吐 `0.981`、P99 `1.018`，真实安全热循环约
`7.8k ops/s`；独立 SLO 工件中的热循环约 `8.5k ops/s`。

## 代码结构

```text
kubelet_cpu_manager_handoff_validator/
  limits.py       # ResourceLimits、2s/85%/10% 门禁常量
  bounded.py      # BoundedMap/BoundedQueue/BoundedRing 与对象字节计量
  errors.py       # 栅栏、容量、冲突、拓扑和事务异常
  models.py       # CPU/Pod/Allocation/Affinity/Wait/Reclaim/WAL/Process 模型
  engine.py       # 事务状态机、选核、调整、回收、重启对账、队列泵
  oracle.py       # 独立不变量检查与负对照记录分析
  legacy.py       # 无代次、无事务、无界缓存的 NaiveCpuManager 负对照
  scenarios.py    # canonical 事故、回滚剧本、tiny 容量压力
  chaos.py        # 固定种子混沌战役
  performance.py  # 原语实测、SLO 成本模型和配对热循环
  acceptance.py   # 49 项验收聚合
  cli.py          # demo/acceptance/chaos/capacity/benchmark
  __main__.py     # python -m 入口
tests/            # 20 个 unittest，含线程并发
validate.py       # 根目录入口
run_checks.sh     # compileall + unittest + strict acceptance + 报告断言
```

## 编程式使用

```python
from kubelet_cpu_manager_handoff_validator import CpuManager, Oracle
from kubelet_cpu_manager_handoff_validator.models import PodRecord

manager = CpuManager()
manager.initialize_topology([0, 1, 2, 3, 4], shared_only_cpus=(0, 1))
pod = PodRecord("pod-a-uid", "pod-a", requested_cpus=1, container_id="c-a")
manager.register_pod(pod)

result = manager.submit_pod(
    pod, at_ms=100, allocation_id="alloc-a", target_cpus=(4,))
assert result.ok

switch = manager.adjust_allocation("alloc-a", target_cpus=(2,), at_ms=200)
assert switch.ok

report = Oracle().check(manager)
assert report.ok, [v.to_dict() for v in report.violations]
```

## 映射到真实 kubelet

- 将 `manager_epoch` 映射为 kubelet 进程/CPU Manager 实例 incarnation，写入
  checkpoint 或节点租约；重启后旧进程的回调和缓存句柄必须失效。
- 将 `topology_epoch` 映射为节点 CPU set/拓扑版本；`cpu_manager_state`、
  topology manager 和 CRI 观测必须基于同一版本提交。
- 分配记录应包含稳定 Pod UID、container ID、Pod generation、allocation revision
  和 lease token；完成、回收、cpuset 更新 ACK 必须校验完整栅栏。
- 拓扑收缩和 Pod 重绑应进入同一事务/outbox 结果：准备、校验、提交、失败回滚；
  不能先改内核 cpuset 或缓存再逐步补偿。
- CPU 释放不能只删除内存位图；应确认 CRI/进程 affinity 已离开该核，或通过
  容器停止/cgroup 重写完成回收，再把 CPU 放回共享/独占池。
- 等待队列、亲和表、分配表、拓扑缓存和审计/WAL 都需要条目数与字节预算；
  故障租户和突发 Pod 使用背压、每租户/全局配额和可观测拒绝计数。
- 共享池位图必须从当前权威拓扑和有效独占租约派生，不能保留已 fence 的旧独占
  记录；未受影响 Pod 的绑定不应被全局锁或全量重建阻塞。

## 范围说明

本仓库是可执行的问题复现与验收参考器，不直接修改 Kubernetes/kubelet 源码，也不
操作真实节点 CPU 亲和。它用确定性逻辑时钟、进程观测表和内存状态机验证协议不变量；
接入真实 kubelet 时，应将这里的栅栏、事务顺序、回收确认和有界状态映射到
`pkg/kubelet/cm/cpumanager`、checkpoint、topology manager 与 CRI 调用链。
