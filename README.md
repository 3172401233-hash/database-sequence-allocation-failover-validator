# database-sequence-allocation-failover-validator

代次栅栏式数据库序列块分配的参考实现与故障切换校验器。它用零依赖 Python
模型复现主节点切换、旧主恢复、节点/客户端/代理缓存滞留、代理向新连接重发
旧块、超大预分配和内存无界增长等问题，并自动检查唯一性、代次失效、回收、
5 秒切换、吞吐/P99 阈值和内存上限。

> **边界声明：** 本项目不连接真实数据库、代理或网络，也不做真实持久化。
> `SequenceStore`、`SequenceAuthority`、`CacheOwner` 和虚拟时钟是对共识
> 序列状态、租约、缓存和消息延迟的本地可执行模型。协议规则和容量检查可直接
> 映射到 Raft/Paxos、租约心跳、代理缓存和客户端 SDK；真实部署仍需用实际
> 选举、网络和存储指标复验。

## 要解决的问题

旧实现把 sequence block 当作各节点可长期持有的本地范围，但缺少三个关键约束：

- 块范围没有由单一持久化高水位/共识状态统一授予，主切换后新旧主可能发放重叠范围。
- 旧 epoch、旧主恢复后的本地块和代理缓存没有统一栅栏，过期块仍可继续发号或发给新连接。
- 缓存和等待队列没有硬上限；客户端用越来越大的预分配块规避冲突，加速 ID 空间消耗。

直接把所有旧范围永久冻结、所有新分配跳到超大新代次范围虽然能避免重复，却会
制造大量空洞并耗尽编号空间。本项目采用“**新代次立即栅栏旧票据 + 游标对账 +
未消费残段按新代次交接/回收**”。

## 核心协议：GFBA

### 1. 持久化不相交块授权

- `SequenceStore` 保存单调 `epoch`、下一个未授权高水位 `next_value`、块授权记录和安全回收区间。
- 每次授权一个不可变 `BlockTicket(epoch, block_id, [start,end])`，并从高水位或回收池取一段不相交区间。
- 块大小被限制在 `[1, max_block_size]`；客户端申请 `10^12` 也只会得到 `max_block_size=4096`。
- 旧主故障切换后 `SequenceAuthority.active=False`，再调用 `grant_block` 会抛
  `FencedEpochError`；新主共享同一个持久化 store，因此能看到已提交的块和对账状态。

### 2. 代次栅栏与租约

- 新主选举并提交更高 epoch 后生成 `GenerationFence`。
- 节点、代理、客户端的 `CacheOwner.receive_fence()` 立即把所有更低 epoch 的
  `LocalBlock` 标记为 `FENCED`，上报当前顺序游标并从活动缓存移除。
- 每个本地块还有租约截止时间和心跳续期；即使栅栏消息延迟或丢失，租约到期后
  `LocalBlock.is_usable()` 也返回 false，不能继续发号。
- 续期时若权威返回更高 epoch，所有者会采纳新代次、隔离旧块并申请新票据。

### 3. 旧范围不永久冻结

块内按游标顺序分配：`cursor` 之前的 ID 已交给调用方，必须保留为已确认 ID 或
空洞；`[cursor,end]` 是确定未消费的残段。

- 栅栏处理时上报 `block_id + cursor`。
- 权威把 `[cursor,end]` 加入带属主标记的回收/交接区间。
- 同一所有者下一次取号优先领取自己的残段，但使用**新 epoch、新 block_id 的
  票据**；旧票据仍已失效。
- 若残段来自已消失或无法对账的所有者，它可进入全局回收池供其他新代次块使用；
  无法确认命运的块只形成有限空洞，不会让所有旧范围永久冻结。

### 4. 代理和新连接

- 代理缓存与节点/客户端使用同一套 `BlockCache`、epoch 和租约检查。
- 新连接不能绕过缓存条目检查；命中旧 epoch 或过期条目时会隔离、上报并申请新块。
- 校验场景 `validate_proxy_cache_handoff` 证明：旧块 `[1,16]` 发放 1–5 后切换，
  新连接得到新 epoch 的 `6..16`，没有重复，也没有重发旧块。

### 5. 有界内存和背压

所有缓存和等待状态都有条目数与字节预算：

| 状态 | 默认硬上限 | 强制位置 |
| --- | --- | --- |
| 权威块记录 | `max_authority_blocks=1024`，32 MiB 估算预算 | `SequenceStore.register_block` |
| 节点块缓存 | `max_node_blocks=8`，8 MiB | `BlockCache.add` / `MemoryBudget` |
| 代理块缓存 | `max_proxy_blocks=16`，8 MiB | `BlockCache.add` / `MemoryBudget` |
| 客户端块缓存 | `max_client_blocks=2`，2 MiB/客户端 | `BlockCache.add` / `MemoryBudget` |
| 等待分配队列 | `max_waiters=256`，4 MiB/所有者 | `BoundedWaitQueue.add` |

超过条目数或字节预算会抛 `ResourceLimitExceeded`/`BlockCapacityError`；
等待队列满时计数 `total_rejected`，调用方应快速失败或背压，而不是无限排队。

## 正确性不变量

校验器对轨迹和实时集群同时检查：

1. **任意已确认 ID 不重复**：`UniqueLedger` 记录每个 ID 的首个分配；
   `SequenceCluster.allocate` 发现重复立即抛 `DuplicateIdError`。
2. **旧 epoch/旧节点缓存不能在切换完成后继续分配**：轨迹分析器按
   `cutover_at + new_epoch` 检查；场景还直接调用旧 `LocalBlock.allocate` 和
   旧权威 `grant_block`，确认均被拒绝。
3. **切换后客户端范围按新代次失效**：栅栏投递后旧块状态为 FENCED/不可用，
   后续记录 epoch 必须等于新代次。
4. **允许空洞但不永久冻结旧范围**：已用前缀保留，未用后缀通过游标对账进入
   新代次交接/回收；随机三轮切换中产生了数百次安全残段复用且所有者序号零回退。
5. **故障切换不超过 5 秒**：默认阶段预算为选举 0.80s + epoch 提交 0.10s +
   栅栏传播 0.15s + 用量上报 0.10s + 对账 0.20s = 1.35s；确定性场景实测
   恢复时间约 1.1–1.33s。
6. **正常性能 SLO**：紧凑生产形态热路径 `GenerationBlockAllocator` 与同形态
   基线比较，默认基准要求吞吐比 ≥ 0.85、P99 比值 ≤ 1.10。
7. **内存有真实上限**：测试主动填满等待队列和块缓存，确认溢出被拒绝；
   每个场景断言峰值不超过配置预算。

## 目录结构

```text
sequence_failover/
  limits.py      # 时间、块大小、缓存/队列/内存和 SLO 参数
  memory.py      # 字节估算、MemoryBudget、BoundedWaitQueue
  protocol.py    # Range/BlockTicket/LocalBlock/Fence/Record/Ledger/Clock
  authority.py   # SequenceStore、回收池、SequenceAuthority
  owners.py      # node/proxy/client 共用的有界 BlockCache 和 CacheOwner
  cluster.py     # 集群编排、脚本化 FailoverHandle、统一轨迹/账本
  trace.py       # 任意分配轨迹的重复/旧 epoch/所有者回退分析
  legacy.py      # 题目描述的旧协议故障样本
  hotpath.py     # 部署形态紧凑热路径（性能基准候选）
  benchmark.py   # 基线/候选吞吐与 P99 基准
  validator.py   # 全部场景和 run_validation
  cli.py         # python -m sequence_failover / validate.py 入口
test_sequence_failover.py  # unittest 场景与 API 测试
validate.py                # 根目录便捷入口
artifacts/validation-report.json  # 最近一次完整校验报告
```

## 运行

环境要求 Python 3.8+（当前开发环境为 Python 3.14），无第三方依赖。

```bash
# 运行全部单元/场景测试
python -m unittest -v

# 运行完整校验并生成 JSON 报告（含性能基准）
python validate.py

# 等价模块入口，可指定输出
python -m sequence_failover --output artifacts/validation-report.json

# 只跑正确性/时序/内存场景，跳过墙钟基准
python validate.py --no-benchmark
```

退出码为 `0` 表示全部检查通过，`1` 表示存在失败项。报告包含每个场景的指标、
失败堆栈、性能样本和内存快照。

## 代码示例

```python
from sequence_failover import SequenceCluster, FailoverLimits
from sequence_failover.protocol import FakeClock

clock = FakeClock(0.0)
cluster = SequenceCluster(FailoverLimits(default_block_size=16), clock=clock)
cluster.add_owner("proxy", "proxy-1")

for _ in range(5):
    cluster.allocate("proxy-1", connection_id="old-conn", now=clock.now)

handle = cluster.run_immediate_failover(now=1.0)
record = cluster.allocate("proxy-1", connection_id="new-conn", now=1.1)
print(record.value, record.epoch, record.safe_reclaimed)
# 6 1 True
```

也可以分析任意外部轨迹：

```python
from sequence_failover.legacy import build_legacy_failure_trace
from sequence_failover.trace import analyze_allocation_trace

analysis = analyze_allocation_trace(
    build_legacy_failure_trace(), cutover_at=1.0, new_epoch=1
)
print(analysis.passed, analysis.violations)
```

## 最近一次校验结果

在当前容器执行 `python validate.py` 的结果为 `8/8 checks passed`：

- 旧协议样本检出 10 个重复 ID 和 8 条切换后旧 epoch 分配。
- 12,000 次干净负载全部唯一，所有者序号零回退。
- 3 轮随机故障切换共 960 次分配全部唯一，切换后旧代次分配为 0。
- 代理旧块交接得到新代次 `6..16`，重复数为 0。
- 巨大预分配请求被限制到 4096；等待队列/块缓存溢出均被拒绝。
- 确定性故障恢复最大约 1.33s，低于 5s 预算。
- 最近一次报告的性能基准吞吐比值约 0.93（阈值 0.85），聚合 P99 比值约 1.01（阈值 1.10）；多轮运行中吞吐中位数比值通常在 0.93–1.00。

这些数值是本地参考模型/当前机器上的结果；`artifacts/validation-report.json`
保存完整样本，性能数字会随机器负载波动，CI 中应使用固定规格和中位数门槛。

## 生产落地映射

- `SequenceStore` 的 epoch、`next_value`、块授权和回收提交应放入 Raft/Paxos
  或等价共识状态；块授权必须在响应客户端前提交。
- `GenerationFence` 可通过 leader lease、成员变更通知、代理长连接广播和客户端
  下次请求的 fencing rejection 多重通道传播。
- `MemoryBudget` 的字节估算在生产中可替换为容器内存指标、对象池计数和
  有界 LRU；条目数上限仍应保留为硬性保护。
- 基准中的 `GenerationBlockAllocator` 对应 SDK/代理热路径；富 `CacheOwner`
  对应需要完整审计、对账和故障注入的校验模型。
