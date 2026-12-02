# 初始下单可靠性实验与架构决策

## 决策问题与事先约定

基线 `86dbf35`。一次资格占用，应当对应一张有效订单，或者能查明的待办。应用退出、发布结果不确定、MQ 积压时，单凭时钟流逝就释放资格，会使仍在途的旧订单与下一次抢购争用同一份库存。实验比较按原实现回滚与保留资格向前重投。实验目标为同一申请最终只扣一份库存。

正常档目标为 150 请求/s 时受理 P99 <100 ms，有效落库吞吐相对基线降幅不超过 10%。峰值档观察 429、受理延迟与排空。正确性比较逐用户订单、Redis 占用、DB 剩余库存和队列终态；HTTP 200、broker confirm 和数据库提交各自计数。将错误补偿与 DB 超卖分别记账，即使 DB 条件扣减拦住了超卖，Redis 多放出的资格仍是用户损失。故障后未在观察期收敛的请求单列；“无人可重试”须结合代码路径及实际残留证明。注入次数由实验者选择，不能估算生产发生率。

## 基线为何值得改

`VoucherOrderServiceImpl.seckillByRedis` 先执行 `seckill.lua` 修改 stock 与用户 Set，返回后生成雪花 ID 并调用 RabbitTemplate。同步异常和 `RabbitConfirmConfig` 的失败分支分别尝试回滚。回滚 Lua 仅检查用户仍在 Set，无法区分同一用户的新旧尝试。日志所说的定时对账在这条链路上没有对应的重投任务。`VoucherCacheTask` 对缺失库存做 SET NX，也无法找出某个用户丢失的订单。

消费端把消费日志、订单、超时消息、DB 分桶扣减置于同一事务。重复消息通常命中 msg_id，重复业务单则走 Redis 库存补偿；这两种冲突语义不同。数据清理会删除七天前的消费日志，原来的“看到订单唯一键冲突就补库存”在超长重放时也可能出错。超时退款的 CAS + 同库 outbox 可以恢复**已创建订单**的退库，无法追溯尚未生成 ID 的预扣。

历史压测固定 16 桶、8 消费者、连接池 10。均匀放行 180/s 时落库约 180/s；全员换桶时落库仅 53/s，停流约 171 秒才排空。历史开环正常档成功 TTFB P99 约 6 ms。若以“十秒没查到订单”作为释放资格的依据，系统健康但有积压时也会释放仍然有效的资格。详见 [库存分桶实验](STOCK_BUCKET_EXPERIMENT.md)。

## 参考实现与迁移边界

- RabbitMQ 明确提示连接中断后未确认消息可能已到达，应允许重发与消费幂等。mandatory return 表示没有匹配路由；Spring AMQP 在启用 returns 与 correlated confirms 时可以关联返回消息。ack 且没有 return 是本拓扑里初始发布的完成条件，订单提交仍需查 DB。[RabbitMQ 可靠性](https://www.rabbitmq.com/docs/reliability) · [Spring AMQP 发布确认](https://docs.spring.io/spring-amqp/reference/amqp/template.html)
- Magento Inventory 把预留的库存、SKU、数量、元数据写入 reservation 表，批量追加可以保留可追查的扣减依据。该思路有助于决定“在哪里留下身份证据”。照搬每次成功都同步追加 SQL，会把数据库写成本提前到本项目的入口。[Magento SaveMultiple 源码](https://github.com/magento/inventory/blob/develop/InventoryReservations/Model/ResourceModel/SaveMultiple.php)
- 开源秒杀 FlashSale 实际用 RocketMQ 半消息，回查读取库存流水，INIT 返回 UNKNOWN，已提交才确认；本地创建订单时还会先扣 Redis 再保存订单及更新流水。Broker 能回查本地事务决议，但 Redis 写和 MySQL 回滚仍各有故障边界。迁移需要引入回查记录并改变当前 RabbitMQ 协议，仓库宣称的 TPS 不可移用。[事务监听器](https://github.com/DateBro/FlashSale/blob/de0f9a9c452ebce3695f0eaffd39f44796addc37/miaosha/src/main/java/com/imooc/miaosha/mq/MqProducer.java#L55-L95) · [本地事务](https://github.com/DateBro/FlashSale/blob/de0f9a9c452ebce3695f0eaffd39f44796addc37/miaosha/src/main/java/com/imooc/miaosha/service/Impl/OrderServiceImpl.java#L42-L79)
- 事务 outbox 依赖业务变更与消息记录在同一个本地事务提交。Redis 已扣后单独 INSERT MySQL outbox，前面仍有进程退出窗口。反过来，若以 DB 事务作为受理点，可把订单、库存与后续消息一次提交；入口需等待 DB，且本仓库的纯 DB 基准接口未实现与异步接口相同的超时生命周期。[Transactional outbox](https://microservices.io/patterns/data/transactional-outbox.html)
- Redis Stream 用 XAUTOCLAIM 接管超时未签收的条目，适合批量消费和多 worker；接入 Rabbit 需再维护 consumer group、PEL、确认及修剪。ZSet 可按到期时间限量领取，用同一 orderId 重试。两者的持久性均取决于 Redis 本身；AOF everysec 仍有掉电丢失窗口。[XAUTOCLAIM](https://redis.io/docs/latest/commands/xautoclaim/) · [按 score 获取到期记录](https://redis.io/docs/latest/commands/zrangebyscore/) · [Redis 持久化](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/)

## 两个实验组

```mermaid
flowchart LR
  A[请求] --> B[Redis Lua 扣库存并占资格]
  B --> C[JVM 生成订单号]
  C --> D[RabbitMQ 创建队列]
  C -->|发送异常| R[按用户退库存]
  D -->|发布失败回调| R
  D --> E[MySQL 事务建单]
```

A 组保持原版本。所有确认都正常时额外维护成本最低。若在 B 和 C 之间退出，即使查询 DB 与队列都为空，也没有重投载荷。

```mermaid
flowchart LR
  A[请求生成订单号] --> B[同一 Lua 扣库存并写 ZSet 待办]
  B --> C[即时发布原订单号]
  C --> Q[RabbitMQ 创建队列]
  Q -->|正向确认且有路由| Z[删除对应待办]
  B --> T[定时限量领取到期记录]
  T --> C
  Q --> D[原 MySQL 事务幂等建单]
  U[按用户及券查询] --> D
```

B 组保留 Rabbit 削峰和成功消息的快路径。遇到发送不确定就保留原资格；即使晚到两份，两个副本代表同一申请。正常请求额外支付一次脚本内写和确认后的清理，避免给每个已确认但消费较慢的订单持续制造副本。长时间阻塞须对新受理施加上限，对既有待办保留恢复能力。同一 Lua 隔离并发，但 Redis 脚本发生运行时错误并不会撤销已执行的写入，需预检键类型与参数。

## 不进入本轮 A/B 的设计

| 设计路径 | 适用场景 | 本项目的取舍 |
|---|---|---|
| Lua → XADD → relay → Rabbit → MySQL | 希望所有消息有日志和消费组接管 | 同样能保留进程退出前的意图，但每次发布都走 relay，需管理 PEL 和保留策略。替换 Rabbit 为 Stream 则还需迁移延迟、重试和死信处理。 |
| 入场限流 → DB 事务写库存、订单与后续 outbox → HTTP 确认 | 有明确的低峰值上限且需要同步终态 | 方案简单且能直接回答用户。极端桶倾斜时本项目已观察到明显 DB 积压，直连后排队将回到入口。本轮未压测功能等价的 DB 实现。 |
| 预扣 → 超时 → DB CANCELLED/CREATED 唯一终态 → 异步补 Redis | 业务要求“最晚 T 秒放弃” | 必须由取消和迟到建单竞争同一条 DB 决议，再以 orderId 幂等退库。当前业务更看重保留原抢购机会，暂不为自动作废引入终态写与补偿任务。 |
| 定时比对 DB 总量与 Redis → 告警 | 人工诊断、活动结束核账 | 差额反映不了具体受影响用户，积压与丢失也会产生相同差额，无法安全决定该退哪一单。 |
