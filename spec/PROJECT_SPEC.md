# Voucher Engine 接口与订单状态

服务使用 JDK 17、Spring Boot、MyBatis-Plus、MySQL、Redis 与 RabbitMQ。[项目概览和性能证据](../README.md)

## 接口

| 路径 | 行为 |
| --- | --- |
| `GET /api/voucher/{id}` | 查询券详情，使用布隆过滤器、逻辑过期与异步重建 |
| `POST /api/voucher/{id}/warmup` | 将库存预热到 Redis |
| `POST /api/voucher/{id}/seckill-db` | 传入 `userId`，走数据库同步下单路径 |
| `POST /api/voucher/{id}/seckill` | 传入 `userId`，Lua 预扣后异步下单，返回订单号时可能仍在等待落库 |
| `POST /api/order/{orderId}/verify` | 仅允许待核销订单转入已核销 |
| `POST /api/voucher/{id}/offline` | 下架指定券 |
| `POST /api/voucher/{id}/reconcile` | 触发库存对账，默认检查静默条件 |

[券管理](../src/main/java/com/engine/voucher/controller/VoucherController.java) · [下单](../src/main/java/com/engine/voucher/controller/VoucherOrderController.java) · [核销](../src/main/java/com/engine/voucher/controller/OrderController.java)

## 核销与退库

[订单更新条件](../src/main/java/com/engine/voucher/mapper/VoucherOrderMapper.java)要求核销和超时退库都从状态 0 开始。核销成功转为 2，超时退库转为 3。超时扫描将退库任务与数据库变更一起提交，由后台任务更新 Redis。另有[恢复任务](../src/main/java/com/engine/voucher/task/SeckillPendingRecoveryTask.java)为需要补偿的未落库订单写入状态 4 的墓碑，阻止迟到消息重复扣减库存。

## 早期实现与测量边界

早期版本使用延迟队列处理超时。AI 参与的初期实现曾遗漏异常分支和消息投递保护，后续演进见[分桶实验](STOCK_BUCKET_EXPERIMENT.md)、[批量消费和超时扫描](P0_HANDOFF.md)及[故障与延迟记录](PERFORMANCE_TROUBLESHOOTING_PLAYBOOK.md)。

早期单机记录（`b479792`，1,000 并发抢 100 张券）报告同步路径 520.0 QPS、P99 1,020 ms，异步路径 1,604.8 QPS、P99 309 ms。当时记载两组各落库 100 单。该记录只反映当时的请求表现，未提供可在此复算的原始序列，不用于比较后续开环落库 TPS。
