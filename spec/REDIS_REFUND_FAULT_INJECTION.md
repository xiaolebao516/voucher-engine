# Redis 退款补偿故障注入（待执行）

## 设计与范围

- 仅覆盖真实异步下单的超时退款。DB CAS、原库存桶回补、`REDIS_REFUND` 本地任务在同一个事务；纯 DB 基准路径保持原样。
- 退款消费者不直接访问 Redis，事务成功后 ACK。单独 relay 每 3 秒最多扫描 100 条，Redis 故障时不依赖 Redis 成功才能记录退款。
- Lua 以 orderId 做幂等。Redis 成功但 DB 状态更新失败时，任务可重放；失败保持 status=0，10 秒起指数退避、最大 600 秒，避免 7 天终态清理删除未完成补偿。
- 缺库存 key、缺用户记录、类型异常不创建库存，不猜测补偿已完成，保留待处理任务并告警。下架/数据丢失后的任务需停流、对账、人工结案；此处不提供主从丢数据自动恢复。
- 幂等集合 `seckill:refund:<voucherId>` 不设自动 TTL；活动彻底结束且确认所有旧任务无重放可能后才可清理。集合生命周期和 Redis 数据丢失恢复属于后续工作。现有脚本使用独立 Redis 实例，未扩展到 Cluster；Lua 错误并不自动回滚。
- 不改变初始抢券投递失败、重复下单补偿、缓存自动回填或退款后的 DB 唯一索引语义。

## 验收前提

只在独立、可丢弃的测试环境执行。不要停共享 Redis，不要清空现用 DB/Redis/MQ。A/B 分别使用旧 HEAD 9f8409bd5910a1b1329ec419b85e213445339292 与本改动提交；相同硬件、16 桶、8 下单消费者、连接池 10、限流开启、全局 180/s。每轮重新初始化测试环境，Redis 使用 AOF 且 stop/start 同一容器（不是删除/重建容器）。记录具体版本、配置、原始数据；不得将下面预期当成实测。

## 1. 确定性故障场景

1. 用专用券 1（活动有效、上架、总库存 S=1000、16 桶均匀初始化）预热 Redis，确认 DB 桶库存总和和 Redis 都为 1000。确认本地消息表、订单、相关 MQ 队列均为本轮空白。
2. 复用已审查的压测工具：`node bench/load.js 100 2 seckill --duration --rate=150 --proc-id=51`（预计 300 次请求，实际以输出为准）。记录 offered/sent/HTTP 受理。等下单队列 Ready 与 Unacked 均为 0，校验受理数、实际落库数 N、库存、用户集合和 ORDER_TIMEOUT 投递状态一致。
3. 在 Redis 停止前记录 MySQL 与 Redis 库存均为 S-N、Redis 用户集合 N。确认所有订单均待核销，未自然到 15 分钟超时；不再发送抢券请求。
4. 停止本轮专用 Redis 容器，确认 ping 失败。保持 MySQL 和 RabbitMQ 可用；通过 RabbitMQ 管理 API 向 `order.dlx.exchange` 以 routing_key=`order.timeout` 发布这 N 个订单 ID 的文本消息（content_type=text/plain，delivery_mode=2）。这等价于触发真实超时消费路径，无需更改延迟队列 TTL；原延迟队列消息仍会稍后重复投递。记录消息是否成功路由及输入数。
5. 固定故障观察窗口，例如 60 秒。每 1 秒采集 MySQL 退款数、DB 库存、`REDIS_REFUND` pending/sent、timeout Ready/Unacked、Hikari active/pending、错误日志。旧版 Redis 调用可能等待超时，必须报告未完成的退款数，不要无限等待或把未处理当丢失。新版预期：退款 CAS 与任务一一对应，Redis 不可用也可提交退款；任务保持 pending；不依赖 Redis 命令完成 ACK。
6. 启动原 Redis 容器，确认 ping 成功与 AOF 数据保留（测试 Redis 暂不可用，不是主从数据丢失）。等待处理完毕或达到事先规定的 180 秒恢复观察上限。每秒记录状态；超过上限如实报告 pending、错误和积压。旧版若有 Redis 失败后已 ACK 的退款，可能遗留少卖；新版目标为 DB 总库存=Redis 库存=S，退款任务数=N、全部 status=1、用户集合空、幂等标记数=N。
7. 重复发布同一批 timeout 消息：验证 DB 退款数不变、任务数不变。再模拟 Lua 已成功、DB 状态未更新：仅在独立测试库中把一个已完成的 REDIS_REFUND 任务改回 status=0、next_retry_time=NOW()，等待 relay；确认状态恢复为1、Redis 库存不增加。此操作是重放窗口模拟，不宣称真的杀过进程。

## 2. 并发与指标

先完成上述小规模确定性测试，再用 S=10000，150 QPS × 20s，3 轮独立 A/B；仍以 N=实际已提交订单数为准。故障窗口可保持 60 秒；恢复观察上限按 N、100 条/批与 3 秒 fixedDelay 重新明确并在 A/B 一致，避免将正常限速排空误判为故障。记录：
- 退款提交 TPS = 单位时间 status=3 增量；不把 HTTP 受理或 MQ ACK 当提交。
- Redis 补偿完成 TPS = 单位时间 REDIS_REFUND status=1 增量；旧版无该任务表口径，比较库存差和 DB 完成时间。
- pending 数/恢复时间、故障期间退款提交数、MySQL 行锁时间/连接池等待；成功与拒绝 HTTP P99 分开记录，故障期不发新抢券时不要杜撰 HTTP P99。
- 控制变量：版本之外的消费者数、池大小、分桶、限流、请求速率/ID、Redis 超时配置、监控间隔、故障时刻和持续时间完全一致。
- 业务验收：无重复退款、无多加库存、无未解释任务、订单实际退款桶正确。恢复后重新发起新用户请求前先对账。

## 3. 采样 SQL（专用测试券 1）

```sql
SELECT status, COUNT(*) FROM tb_voucher_order WHERE voucher_id=1 GROUP BY status;
SELECT SUM(stock) FROM tb_voucher_stock_bucket WHERE voucher_id=1;
SELECT l.status, COUNT(*), MAX(l.retry_count)
FROM tb_local_message l JOIN tb_voucher_order o ON l.biz_id=CAST(o.id AS CHAR)
WHERE l.biz_type='REDIS_REFUND' AND o.voucher_id=1 GROUP BY l.status;
```

Redis 恢复后分别执行 GET seckill:stock:1、SCARD seckill:order:1、SCARD seckill:refund:1；不要在失联期间把查询错误当作 0。故障前后采集 rabbitmqctl list_queues name messages_ready messages_unacknowledged messages consumers。

验证状态：新增自动化用例 RedisRefundOutboxTest，尚未运行。故障注入和压测尚未执行。
