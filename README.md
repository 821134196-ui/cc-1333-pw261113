# 批作业迁移器（Batch Job Migrator）

一个**零第三方依赖**（Python 3.10+ 标准库）的小型集群批作业迁移模拟器。它把
「作业调度 → 分段清单 → 迁移传输 → 回收腾节点」串成一条带形式化校验的完整链路，
并在同一套确定性场景与故障计划下，定量比较两种接管策略：

- **pointwise（逐段接管）**：分段一旦完成持久化并进入清单，立即迁移、立即回收；
- **barrier（整批屏障）**：等所有任务提交完成、SEAL 发布最终清单后，整批搬迁。

要回答的工程问题正是任务原文的两个：**迁移过程中临时空间占用多少？源节点多久能腾出？**
以及在晚到任务、旧纪元回执、中断写入、ACK 丢失、校验损坏、重复投递之下，
中间结果能否做到**不漏算、不重算**。

> 最新一次 5 剖面 × 4 种子 × 2 策略 = 40 组配对实验的完整结果见
> [`results/REPORT.md`](results/REPORT.md) 与 [`results/comparison.svg`](results/comparison.svg)
> （数据：`results/comparison.json` / `comparison.csv`）。

## 结论速览（40 组运行，全部通过 exactly-once 不变量）

| 发现 | 数据 |
|---|---|
| pointwise 更早释放源节点 | **20/20** 个同种子配对；`barrier − pointwise` 平均 **+0.50 s**（剖面均值差 +0.15 ~ +0.93 s） |
| 差异位置 | SEAL→RECLAIM_COMPLETE 迁移相位：pointwise 均值 0.01–0.09 s，barrier 0.16–0.92 s |
| 目标首段处理 | balanced 0.66 s vs 3.85 s；faulty 0.66 s vs 4.56 s；bulk 0.80 s vs 1.72 s |
| 源节点峰值占用 | bulk **13.2 vs 25.8 MiB**；large 5.5 vs 13.0 MiB（pointwise vs barrier） |
| 峰值迁移足迹（含双副本） | 配对平均 barrier 高 **+0.80 MiB**，五个剖面同向 |
| 严格峰值临时空间 | 互有胜负：bulk 因「写入 `.part` 与目标 staging 时间重叠」pointwise 反高 **2.75 MiB**（0/4 更低）；但迁移自身的目标 staging 峰值几乎相同（bulk 5.81 vs 5.74 MiB） |
| 故障吸收（faulty，4 种子合计/每策略） | 12 次中断写入、12 次孤儿清扫、16 次重试（8 超时 + 8 NACK + 8 校验失败）、4 次重复 ingest/ACK 去重、**12 个 epoch-0 陈旧回执全部围栏** |
| 记录级正确性 | 每次运行 oracle 比对期望记录集合：每条 key 计数恰为 1，重复段处理调用 0 次 |

**选型含义**：以尽快下线节点、压缩 drain 窗口、或约束源端「已持久化待搬」堆积为目标时，
选 pointwise；若临时盘配额按任意时刻 `.part + staging` 叠加的硬峰值卡死、且单段极大，
barrier 的瞬时曲线更平滑，但代价是源端整批堆积与 0.15–0.93 s 的释放延迟。
对 pointwise 限制 `max_inflight` 与写入/传输速率即可压平重叠峰值。两种策略的正确性保证完全相同。

## 快速开始

```bash
# 1) 针对性故障场景（全部故障类型手工编排）+ faulty 剖面种子扫，打印 13 项不变量
python3 -m migrator verify            # 默认 --seeds 6
python3 -m migrator verify --seeds 4

# 2) 五剖面 × N 种子 × 两策略矩阵，生成 results/ 下 JSON/CSV/SVG/REPORT.md
python3 -m migrator compare --seeds 4
python3 -m migrator compare --profiles balanced bulk --seeds 2 --out-dir /tmp/mig

# 3) 单场景事件轨迹演示（真实文件协议在临时 workdir 上执行）
python3 -m migrator demo --strategy pointwise --trace-lines 120 --keep

# 4) 单元/端到端测试（11 个用例，含子进程 CLI 与 SVG 产物校验）
python3 -m unittest discover -s tests -v
```

可选安装后使用控制台脚本（非必需，`python -m migrator` 即可）：

```bash
pip install -e .          # 提供 `migrator verify|compare|demo`
```

环境要求：Python ≥ 3.10（开发于 3.11），**无任何第三方运行时依赖**；SVG 图表由
`migrator/charts.py` 直接生成，不依赖 matplotlib。

## 系统模型

- **离散事件仿真内核**（`migrator/sim.py`）：虚拟毫秒时钟 + 堆事件队列，
  事件按 `(at, seq)` 排序；每个场景用确定性 `random.Random` 派生种子，
  同一场景 + 同一故障计划在两种策略间严格配对。
- **真实文件系统分段协议**（`migrator/store.py`）：仿真不只记账——分段字节真的写到
  每个运行独立的 workdir：
  `segments/tmp/<seg>.<attempt>.part` → `flush()` + `os.fsync()` →
  `os.replace()` 原子发布到 `segments/<seg>` → 原子重写 `manifest.json`
  （manifest 先写临时文件再 replace）。中断写入留下带前缀的孤儿 `.part`，
  绝不进入清单；恢复有「登记孤儿精确删除」与 SEAL 时「全量 glob 清扫」两道。
- **节点与消息**（`nodes.py` / `bus.py`）：`SourceNode`（ACTIVE→DRAINING→
  SEALED→FREED）、`TargetNode`（staging → 校验发布 → 有界续算线程池）、
  `MigrationController`（调度轮询、分配、在途窗口、自适应超时与重试、回收编排）、
  `JobScheduler`（任务按时提交、失败重试、`all_tasks_done`）。
- **虚拟带宽/延迟**（`config.py`）：写入/读回/链路/目标写/续算吞吐与消息延迟均为
  虚拟 ms 级模型；ACK 超时按分段大小自适应
  （读回 + 传输 + 目标写 + 4×RTT + 底板 + 余量）。

## 正确性机制（任务的三个难点如何被解决）

1. **只有持久化完成的分段才能交接**：迁移准入集合只来自源端 `manifest.json`；
   清单条目携带 `sha256` 与大小。中途写入的 `.part` 不在清单中，控制器的
   STATUS_LIST 永远看不到它们；中断后由孤儿清扫 + 任务重试写出新 attempt。
2. **很晚的任务提交**：DRAIN_BEGIN（默认 600 ms）后控制器持续轮询
   `POLL_STATUS/STATUS_LIST`（含条目清单与 `active_writers`）；SEAL 条件是
   `scheduler.all_tasks_done AND active_writers == 0`，并额外等待
   `seal_grace_ms` 让在途发布落盘。晚到任务自然进入下一轮清单并被 pointwise
   即时接管、被 barrier 在 SEAL 时一次性纳入最终清单。
3. **旧纪元回执**：每次下线有 fencing epoch（当前 `1`），DRAIN_BEGIN/SEAL 消息
   携带纪元；场景在首次分配后注入 3 条 epoch `0` 的 `COMMIT_RECEIPT`
   （「目标领到迁移任务后又收到源节点旧回执」）。源控与目标对 `epoch < current`
   的消息一律计数 `stale_epoch_receipts` / `fenced_control_rejected` 并丢弃；
   回执本身只是**咨询性**消息，从不驱动账本状态。
4. **至少一次迁移 + 幂等收敛**：
   - 传输帧携带分段原始字节与哈希；目标写 `staging/<transfer_id>/`，
     落盘后校验 sha256：坏哈希 → `MIGRATE_NACK` → 控制器退避重试；
   - ACK 按 `(segment_id, sha256)` 关联而非 `transfer_id`，ACK 丢失触发
     超时重试，重试使用新 `transfer_id` 但同一分段；
   - 目标清单以 `segment_id + 内容哈希` 为键：重复分配直接回 ACK
     （`duplicate_assignments`）、重复传输数据命中已发布段直接 ACK
     （`duplicate_transfer_data`）、重复 ingest 走 `published|duplicate`
     幂等路径（`duplicate_ingest`）；
   - 总线可按计划丢弃 ACK、翻转字节、复制投递（`bus.py` 另有种子概率故障开关）。
5. **回收与腾节点**：每段 ACK 后控制器发 `RECLAIM_SEGMENT`（带期望哈希围栏，
   哈希不符拒绝删除；删除与清单重写幂等）；全部段回收后发 `RECLAIM_ALL`
   （带排序摘要），源端回 `RECLAIM_COMPLETE`，控制器记录 `node_freed_ms` 与
   `time_to_free_ms`。仿真不立即停止，而是等待陈旧回执全部被围栏且 oracle
   `account_complete()` 后才收尾，保证尾部事件（延迟触发的旧回执）被执行。
6. **记录级 exactly-once 预言机**（`oracle.py`）：记录帧为
   `uint16 key_len + key("job:task:seq") + uint32 payload_len + payload`；
   场景构造时生成期望记录集合。续算处理器对每个记录 key 只接受一次、对每个分段
   只处理一次（重复分段调用走缓存输出并计防御性计数）；运行结束
   `account_complete()` 断言 key 集合相等且每条计数恰为 1。
   `verify.py` 在此之上还有 13 项不变量检查（清单哈希一致、
   `first_persist ≤ first_assign`、`ack_at < reclaim_at`、故障确实触发且被吸收、
   计数非负、腾节点时间为正等），矩阵中任一运行不过则 `run_matrix` 直接抛错。

## 两种策略的唯一差异

`controller.py` 中两个策略类共享全部调度/协议/回收代码，只改变「何时把新清单条目
放入迁移队列」：

- `PointwiseStrategy.on_new_entries(entries)`：每轮 STATUS_LIST 发现新持久化条目
  立即 `enqueue`；SEAL_ACK 后再 `_reconcile` 兜底最终清单。迁移与任务写入时间
  重叠，在途窗口受 `max_inflight=4` 约束。
- `BarrierStrategy.on_new_entries(entries)`：只登记不迁移；`on_sealed(final_entries)`
  时把全部条目一次性入队。SEAL 前源端累积全批持久化分段。

因此配对比较的差异只能来自入队时机，不存在策略间协议或故障计划的不公平。

## 故障与剖面

`scenario.py`：

- 故障计划是确定性字典，键为 `(segment_id, attempt)`：
  - `WriteInterrupt`：写到一半中断（可指定 fraction）或 `before_publish`
    （已写完整前缀但未 replace），随后按 `recovery_delay_ms` 触发孤儿恢复/重试；
  - `MigrationFault`：`drop_ack`（ACK 被总线丢弃）、`corrupt`（传输中点翻转 1 字节）、
    `dup_transfer`（总线复制一份传输）；
  - `StaleReceipt`：在某分段首次分配后 `delay_after_assign_ms` 注入 epoch 0 回执。
- 剖面 `PROFILES`：`balanced`（常规小分段）、`late`（晚提交尾巴长）、
  `large`（多段大记录）、`bulk`（少数极大分段、短晚尾）、`faulty`
  （按稳定种子哈希抽样注入全套故障）。`build_correctness_scenario()` 是手工编排的
  全故障场景（10 任务 / 12 分段，其中一个分段连续两次写入中断），用于
  `verify` 与 `demo`。

## 指标与产物

`metrics.py` 在 t=0 与每个事件后采样 9 元组：虚拟时刻、源端已持久化字节、
源端写入中字节、源端孤儿字节、目标 staging 字节、目标已发布字节、目标输出字节、
临时空间合计、总足迹；并记录各关键时间戳与全部计数器。

- `peak_temp_bytes` = `source.writing + source.orphan + target.staging` 的峰值；
- `peak_footprint_bytes` = 所有 store 计数器之和（含源/目标已发布双副本与输出）；
- `time_to_free_ms` = `RECLAIM_COMPLETE` 时刻 − `scenario.drain_start_ms`；
- `migration_phase_ms` = `node_freed_ms − sealed_at_ms`（剥离等待晚任务的共同尾巴，
  是策略差异最干净的信号）；
- `benchmark.py` 聚合 mean/median/min/max 与**同种子配对差值**（barrier −
  pointwise、各自获胜次数、逐种子明细），写出：
  - `results/comparison.json`（完整报告，含每行原始 summary）；
  - `results/comparison.csv`（每行一个运行的全部指标）；
  - `results/comparison.svg`（三面板分组柱状图，浅色/深色双配色、悬停 `<title>`
    精确值、直接数值标注；调色板经色觉安全校验脚本验证）；
  - `results/REPORT.md`（数据驱动的中文报告，结论数字全部由本次聚合生成）。

## 目录

```
migrator/
  sim.py        # 确定性离散事件内核
  model.py      # 记录帧、SegmentSpec、Trace、id/哈希工具
  store.py      # 真实文件分段协议、清单、孤儿、回收、字节记账
  config.py     # RunConfig（时序/带宽/并发/故障概率）
  bus.py        # 虚拟消息总线（延迟/抖动/丢弃/复制）
  oracle.py     # 记录级 exactly-once 预言机
  scenario.py   # 任务/分段/故障计划与五个剖面
  metrics.py    # 采样、峰值、时间戳、计数器
  nodes.py      # SourceNode / TargetNode（状态机 + 协议处理）
  controller.py # JobScheduler、Pointwise/Barrier、MigrationController
  verify.py     # 13 项不变量
  engine.py     # 单次运行装配点（workdir/RNG/停止条件/清理）
  benchmark.py  # 矩阵、聚合、CSV/JSON/Markdown
  charts.py     # 零依赖 SVG 图表
  cli.py        # verify / compare / demo
tests/test_migrator.py
results/        # 最近一次矩阵产物（可随时重新生成）
```

## 扩展思路

- 新增剖面：在 `scenario.PROFILES` 加一份任务/分段规格即可，故障抽样沿用
  `_stable_profile_seed` 的确定性种子派生；
- 调参对比：`run_matrix(..., cfg_overrides={"max_inflight": 2, "link_bw": ...})`；
- 接真实执行器：把 `store.py` 的本地目录换成对象存储/分区客户端、把 `bus.py`
  的虚拟投递换成 RPC，协议状态机与幂等/围栏逻辑可直接复用；
- 图表：`charts.PANELS` 声明式增加面板（每个量纲独立面板，勿加双轴）。
