# 分布式 Cron 租约对账器 — 设计说明

## 1. 故障模式与对策

| 原始故障 | 根因 | 本实现的机制 |
| --- | --- | --- |
| 同一计划时间点执行两次 | 多个 worker 同时自认持有有效租约 | 元数据存储中的分片租约是唯一权威；每次颁发带单调递增 **fencing token**。`claim_execution` 对 `(schedule, generation, planned_at)` 做原子插入，同一时间点只有一条执行记录 |
| 时间点因旧 worker 存活被静默跳过 | 抢占式锁 + 无对账 | 每个计划维护持久化 **水位线**，到期未执行的点不推进水位；下一个 owner 的对账循环必然重新发现，绝不静默跳过 |
| 延迟心跳让已撤销执行者继续产生副作用 | 本地租约状态与外部系统无联系 | 心跳在存储侧被拒绝（token/owner 不匹配或已过期即返回 `None`）；外部副作用经 `FencedSink`，高水位 token 与存活性双重校验，旧 epoch 提交抛 `FencingViolation` |
| 回滚后已取消计划重新进补跑队列 | 配置身份缺少代际、水位线无主 | 计划身份含 `generation`；取消写入**墓碑**，回滚部署同代或更旧代际仍保持 `CANCELLED`；部署时丢弃新配置中不存在 key 的水位线，回滚无法合成追溯补跑 |
| 高优补跑长期饿死其他计划 | 严格优先级队列无界抢占 | 每 tick 槽位按 80/20 切分，正常触发至少 80%；补跑预算是跨 shard 的全局硬上限；队列项按等待时间 **老化加分**，低优先级最终可超越高优先级 |

## 2. 核心不变量

1. **唯一权威执行者。** 触发点身份是 `exec_key = schedule#genN@planned_at`。`MetadataStore.claim_execution` 原子创建记录；已存在记录时，仅当原 owner 的 token 已失效才允许接管（`attempt + 1`），否则返回原记录。
2. **过期租约/旧 epoch 零副作用。** `FencedSink.commit` 先查 fence 高水位与 `is_token_live`，再查幂等表；fencing 失败不触碰幂等表、不调用外部动作。
3. **结果幂等复用。** 成功副作用以 `exec_key` 存入有界 LRU；重复提交直接返回缓存结果，外部动作零次重放。
4. **缺失时间点显式处理。** 对账三分支：超最大滞后 → 死信（`exceeds_max_catchup_lag`）；超过宽限期且从未 claim → 有界补跑队列（满则 `catchup_queue_full` 死信）；宽限期内 → 立即原子 claim 后作为正常候选。每个被发现的点必然落入「执行记录 / 补跑队列 / 死信」之一，无静默缺口。
5. **故障切换可恢复。** 到期点在推进水位前先 claim，崩溃只留下 `CLAIMED` 记录；该记录随死 token 被新 owner 原子接管（`attempt + 1`）且只执行一次；pop 后执行被 fence 的补跑项重新入队。单 tick 错过点分类数量受 `missed_budget` 限制，时钟跳变不会制造无限工作。
6. **过载不丢点。** 槽位不足时已 claim 的到期点保留在执行记录中并持续作为正常候选轮转，不会被错误重分类为补跑；系统在负载回落后排空积压。

## 3. 租约生命周期

```
acquire（仅空闲/过期可获，新 epoch + 新 token）
   │
   ├─ renew：owner 与 token 必须匹配且未过期，延迟心跳一律拒绝
   ├─ 过期：current_lease 返回 None，其他 worker 在下个 tick 接管
   └─ 接管后新 token 立即 arm 到 FencedSink，旧在途提交被 fence
```

默认 `lease_ttl=9s`、`tick=0.25s`，故障发现到接管的最坏时间为 TTL（≤ 10s 指标内），接管后首个 tick 即恢复派发。

## 4. 时钟调整语义

- 所有截止时间与触发判定走同一个 `Clock`；`SimClock` 同时提供墙上时间与单调时间，单调时间在回拨时不后退。
- **向后跳变**：已执行点有执行记录与幂等表兜底，不会重跑；水位线之后的未来点按新墙上时间重新计算。
- **向前跳变**：跳过的点逐一对账为补跑或死信，受每 tick 扫描上限保护，不会因一次跳变产生无限工作。

## 5. 公平调度

- 每 tick `max_slots_per_tick` 个槽位：`normal = 80%`、`catchup ≤ 20%`，补跑预算在所有 shard 间共享并随完成数递减。
- 正常候选按「最久未派发计划」轮转，计划内按时间顺序，防止计划间饥饿。
- 补跑 `effective_priority = priority + floor(等待时长 / aging_interval)`，老化保证有限等待。
- 无正常到期点时补跑仍受 20% 单 tick 上限约束，但系统整体不会空转：下一 tick 继续消化。

## 6. 内存上限（均为硬限制）

| 结构 | 上限配置 | 溢出策略 |
| --- | --- | --- |
| 租约 | `shard_count`（固定） | 结构本身有界 |
| 计划/墓碑/水位线 | `max_schedules` / `max_tombstones` / `max_watermarks` | 超限拒绝部署 / FIFO 淘汰 |
| 执行记录 | `max_exec_records` | OrderedDict FIFO 淘汰 |
| 补跑队列 | `max_catchup_per_shard` | 入队失败转死信，不丢静默 |
| 死信 | `max_dead_letters` | deque maxlen 淘汰最旧 |
| fence 高水位 | `max_resources` | LRU |
| 副作用去重 | `max_dedup_entries` | LRU，容量应大于最大补跑窗口内的键数 |

`memory_stats()` 可在运行时核对所有集合规模。

## 7. 模块地图

- `reconciler/clock.py`：模拟/真实时钟
- `reconciler/models.py`：触发器算术、计划、租约、执行记录
- `reconciler/store.py`：有界中央存储与全部原子状态机
- `reconciler/effects.py`：fencing + 幂等副作用接收器
- `reconciler/scheduler.py`：tick 对账、公平派发、执行状态机
- `reconciler/kernel.py` / `runtime.py`：确定性模拟内核与真实线程集群
- `tests/`：24 个 `unittest` 用例，零第三方依赖

## 8. 验证方式

```bash
python3 -m unittest discover -s tests -v
```

覆盖：租约过期/接管/延迟心跳、fencing 拒绝、幂等重放、配置回滚墓碑、前后校时、补跑显式化、80/20 配额与老化、全部集合硬上限、抖动 < 1s、吞吐 ≥ 80% 基线、故障切换 ≤ 10s，以及真实线程运行时冒烟。
