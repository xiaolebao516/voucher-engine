# P0 可复用配置草案

状态：**草案**。来源是最近一次正式 S0 通过时的实际配置。新隔离库已批准沿用这里的库配置。本文没有凭证、连接串、主机端口、容器编号或机器信息。

尚未写入新环境的真实预检，也还没有按原流程整理重建和复位步骤。因此**不标已验证**。Neon 的定点候选复核完成前，本文不授权开跑。已经通过的 14 项离线检查不在这里重跑。

证据批次 `20261212T061930Z-preflight-172244`，退出码 0，`verdict=PASS`。同一份记录见 [a39732d 报告](https://github.com/xiaolebao516/voucher-engine/blob/a39732d73abd401a04036df9104a22c27dedd091/REPORT.md)。

## 固定制品

| 制品 | 身份 |
| --- | --- |
| 业务树 | `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` |
| 构建 | Spring Boot 父 POM `3.2.5`，构件 `voucher-engine` `1.0.0`，Java 17 |
| 随 JAR 的库 | MyBatis-Plus `3.5.7`，Redisson `3.27.2` |
| JAR SHA-256 | `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8` |
| `p0v_harness.py` | `b73841664de27a6fed23eb57180e02a4d87db8b0f50b83d8d1d7e4fec63cba02` |
| `load_ids.py` | `a615f5b2060ec2d91407dbefa3462722b47d01e2866042bf3eb5671acb2fef16` |
| 当次 compose 文件 | `9127d81d60f0904e86e6ed7897302f634499d91967f8c71a757ad484422d83aa` |
| 当次 `init.sql` | `fc87bb47b16abf28abbea7cbf90d067945e96b7bccde3271590c596d9fc16f7a` |

预检钉住了前三项运行文件和 JAR。compose 哈希只标识那次文件，文件里有凭证，不能当作可复制的配置。

## 固定镜像

| 角色 | 引用 | 摘要里的版本 |
| --- | --- | --- |
| MySQL | `mysql:8.0` `sha256:7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b` | `8.0.46-1.el9` |
| Redis | `redis:7-alpine` `sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe` | `7.4.12` |
| RabbitMQ | `rabbitmq:3.13-management-alpine` `sha256:606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281` | `3.13.7` |
| 应用 JRE | `eclipse-temurin:17-jre` `sha256:d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f` | `jdk-17.0.21.1+2` |
| 探针 | `python:3.12-slim` `sha256:2f17fc044b579bab302c2e8054d3a686e2cb9a83de48e70534b94cd8ebbe06a9` | `3.12.14` |

## 库配置

这些是预检读到的值，也是启动参数。新隔离测试库沿用这一组，不另设一组。

- 字符集 `utf8mb4`，排序 `utf8mb4_unicode_ci`
- `innodb_flush_log_at_trx_commit=1`
- `sync_binlog=1`
- 缓冲池启动参数 `256M`；预检读到 `268435456`
- 时区 `Asia/Shanghai`
- 只使用该实例自己的库。哨兵一行，值等于该次运行身份
- 八张表：`tb_voucher`、`tb_voucher_stock_bucket`（`stock >= 0`）、`tb_voucher_order`（`uk_user_voucher`，以及 `idx_status_create_time(status, create_time, id, voucher_id, user_id, stock_bucket_id)`）、`tb_mq_consume_log`、`tb_local_message`（`uk_biz`、`idx_status_next_retry`、`idx_status_update_time`）、`p0v_sentinel`、`p0v_http_ok`、`p0v_uncertain_user`
- 初始插入只有一张合成券和一行哨兵。订单、库存桶、发件箱、消费日志都不在初始化插入里

账号是该 MySQL 容器里的管理员，没有第二个业务账号，也没有额外 `GRANT`。这次正式预检实际读到了哨兵、当前库、上面三个持久化变量、`information_schema.INNODB_METRICS` 的 `lock_deadlocks`（`enabled`，计数 0）和 `PROCESSLIST`（没有其他活跃写语句）。`SET GLOBAL innodb_monitor_enable` 在测量函数 `measure()` 里，不在这次 `preflight` 里；这次通过没有执行它。

## Redis 与 MQ

统一可复用 Redis 基线锁定为：`appendonly yes`、`maxmemory 256mb`（实际生效 `268435456`）、`maxmemory-policy noeviction`，不映射宿主机 `6379` 端口。旧 S0 预检读到 `PONG`、`maxmemory=268435456`、策略 `noeviction`；键数量那次预检文件没有记录，标缺测。S6c 执行前必须将上述三项实际生效值（`CONFIG GET appendonly/maxmemory/maxmemory-policy`）作为强制前置核验门禁。

RabbitMQ 配置文件只有 `loopback_users = none`。队列由该 JAR 的 `RabbitMqConfig` 在本栈 vhost 上声明，不是导入的旧定义。预检看到 6 条持久队列，消息都是 0：

| 队列 | 消费者 | 消息 |
| --- | --- | --- |
| `order.create.queue` | 4 | 0 |
| `order.dlq.queue` | 1 | 0 |
| `order.timeout.dlq` | 1 | 0 |
| `order.delay.queue` | 0 | 0 |
| `order.retry.5s.queue` | 0 | 0 |
| `order.retry.30s.queue` | 0 | 0 |

六条队列当时都没有 `message_stats`。创建队列的死信参数、手动 ACK，以及 6 条通道 `confirm=true`（4 条预取 500、2 条预取 250），记录在上述报告的启动观察里，不是 `preflight.json` 的字段。JAR 内的监听配置是手动 ACK、`publisher-confirm-type=correlated`、publisher returns、`mandatory=true`。

## 应用参数

JAR 自带的本机地址和示例口令不是这次通过的配置。实际进程覆盖为：

- 数据源、Redis、RabbitMQ 都用本栈服务名：`mysql:3306`、`redis:6379`、`rabbitmq:5672`
- Hikari `maximum-pool-size=10`
- `seckill.rate-limit.enabled=false`
- 消费者 `concurrency=4`、`batch-size=250`、`prefetch=500`、`receive-timeout-ms=10`
- 进程内端口 `8081`
- 容器时区 `Asia/Shanghai`

## 当时的顺序

1. 空卷上先起 MySQL、Redis、RabbitMQ 和探针。MySQL 首次启动装入上面的 schema。
2. MySQL 健康后，用固定 JAR 和上面的覆盖参数启动应用，让它声明交换机和队列。
3. 应用的券接口可访问后，做只读的 ACK 与 confirm 观察。
4. 再跑正式只读预检。预检本身不启容器、不清理队列。

这一节只说明那次通过是怎么来的。新环境的重建步骤和复位步骤等真实预检通过后再补，补完才把本文改成已验证。

## fault2 复测停在离线差异检查

固定树 `f9e30eba3da3b3474472fc544fe5ed1568498314`。相对上一棵树只改了清单、compose 模板和 `test_fault2_binding.py`。因此只重跑了这一套：7 项里 6 项通过，`test_compose_template_matches_fault2_and_has_no_secrets` 失败。

失败原因是模板里的 `MYSQL_ROOT_PASSWORD:` 含有被禁止的子串 `MYSQL_PASSWORD:`。测试没有改，模板没有改，栈没有创建，没有执行 `GRANT`。种子等待和路径隔离两套这次没有重跑。正式 S0 和 S4a–S6c 没有开始。

## fault2 正式 S0 — PASS

固定测试 `d9a817964fecb14ec7460b5520b290a6526eb59e` 的 `test_fault2_binding` 重跑 7/7。其余两套没有重跑。随后按 `f9e30eb` 清单只建了 `ve-p0v-fault2-20261212`。没有新增 `GRANT`，没有改旧现场和 Fin。

批次 `20261212T072336Z-preflight-172244`，退出码 0，`verdict=PASS`。哨兵 `ve-p0v-fault2-20261212`，库 `voucher_p0vfault2`。双 1，缓冲池 `268435456`。订单、发件箱、消费日志都是 0。`lock_deadlocks` 为 `enabled`，计数 0。RabbitMQ `3.13.7`。六条队列持久且消息为 0；创建队列 4 个消费者。四个业务交换机和六条显式绑定已由应用声明。MySQL 与 Redis 的宿主机端口映射是空的。账号只有容器内 `root` 和系统账号，`PROCESS` 与 `SYSTEM_VARIABLES_ADMIN` 在全局授权里，这是镜像自带的 root，不是新的 `GRANT`。

这次实际 Redis 是 `appendonly no`、`maxmemory 0`、`maxmemory-policy noeviction`。模板没有改写这些值。通道 confirm 没有写进这次预检文件，标缺测。

本环境文件哈希：harness `d4601d2b6f2a28cbc73afbe45abd54d5e0efa5c0c4210984b910197a493071ac`，故障脚本 `5032c1fdad5aac82dbee18685ff998b7eb78f2b6935a9fc5f7922480d5b02ecf`，`load_ids.py` `7130beb6ba6f70971bb32c72f7501da4d1ddf44fa3d2f4bf1552124ab78c6576`，compose `c249f881e7cf659b0eae7c9e942667f2155909e7fd502a48b937b2339bdfbd8a`，init `6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`，JAR 仍是 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`。

S4a 于 `2026-12-12T07:24:16Z` 开始，`2026-12-12T07:31:11Z` 结束，退出码 0，`verdict=PASS`。启动前创建队列 ready 200、messages 200、unacked 0、consumers 0、publish 200。结束后 ready 0、deliver 200、ack 200、redeliver 0、consumers 4。订单 100，库库存 900，Redis 库存 900，批内重复日志 50，补偿日志 50，死信 0。

S4b 于 `2026-12-12T07:31:11Z` 开始，`2026-12-12T07:38:47Z` 结束，退出码 0，`verdict=PASS`。创建队列 publish、deliver、ack 都是 300，redeliver 0，ready 0，consumers 4。跨批重复日志 50，补偿日志 50，补偿核对通过，16 个桶库存不变，订单仍是 100，库库存 900，Redis 库存 900，死信 0。S5 于 `2026-12-12T07:38:47Z` 开始，`2026-12-12T07:41:27Z` 结束，退出码 4，`verdict=INVALID`。压测窗口打中了在途消息：`2026-12-12T07:40:26Z` 订单 50948，创建队列 ready 0、unacked 967、messages 967、consumers 4、redeliver 0。随后对同一应用容器做了正常 `docker stop` / `docker start`，`same_app_restarted=true`。停止后的快照 pending 0、consumers 仍是 4、redeliver 仍是 0；重启后订单数没有增加，停前和结束后都是 87129。`redeliver_delta=0`，恢复证据不成立。订单完整性成立：确认缺失 0、多余订单 0、重复 0、负库存桶 0、死信 0，库库存和 Redis 库存都是 912871。现场保留 `SCENE_HOLD`，没有重跑，S6a、S6b、S6c 没有开始。全文仍不标已验证。

## fault2 Redis 最小修正与 S6c 生效值前置门禁（待复核与 S6c 补跑）

按乐宝裁决，原 `fault2` 候选已提交最小 Redis 配置修正 [`a6ff5c6`](https://github.com/xiaolebao516/voucher-engine/commit/a6ff5c69f2d4e0f98818ee2cb12d2dcac20fa468)（`review/p0v-fault2-binding-20261212`，相对 `d9a8179` 仅改动 `compose.fault2.template.yml`、`test_fault2_binding.py`、`FAULT2_REBIND_CHECKLIST.md`）：

- 固定 `ve-p0vfault2-redis` 启动参数为 `redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction`，不映射宿主机 `6379` 端口；业务 `a3f5c490`、权限、其他端口、补丁与 `init.fault2.sql` 均不变。
- 将 Redis 实际生效运行时值（`CONFIG GET appendonly == yes`、`CONFIG GET maxmemory == 268435456`、`CONFIG GET maxmemory-policy == noeviction`）设为 `s6c-redis-outage` 的强制前置核验门禁；任一项不符拒跑。
- 保留当前 `fault2` 已在跑/已完成的 S4a–S6b 独立结果、不中断在跑场景；待原 GPT 静态复核通过且 S4a–S6b 完成后，仅更新 `compose.yml` 中 `redis` 配置、重跑 `test_fault2_binding.py`、重新采集并钉死新 `compose.yml` SHA-256 与重建后的 `ve-p0vfault2-redis` 容器 ID，并在通过 Redis 生效值门禁与正式只读预检后只补跑同口径 S6c。

全文仍保持**草案**（不标已验证），待 S6c 补跑及复位/重建步骤补齐后再更新。

## fault2 Redis 生效后的正式 S0 — PASS

批次 `20261212T082013Z-preflight-165148`，退出码 0，`verdict=PASS`。哨兵 `ve-p0v-fault2-20261212`，库 `voucher_p0vfault2`。双 1，缓冲池 `268435456`。六条队列消息为 0。订单、发件箱、消费日志为 0。Redis 实际值是 `appendonly yes`、`maxmemory 268435456`、`maxmemory-policy noeviction`。Redis 容器 `33b7f6590f88d88c69c7449baf630b3732c91c9f0ac7740661da8e12f52db725`，没有宿主机端口，卷仍是 `ve-p0v-fault2-20261212-redis`。compose `c80ca2d0e2c0bcd7988ac47891feed9f5a4c34a2063b935fe69f9763ff1ae29e`。故障脚本 `a4306e367589068f9147698d659a26595e0f0bb507322144ca334b3e94c57d8c`。原先那次 S5 仍是 `INVALID`，不改判。`s5b-restart-backlog` 于 `2026-12-12T08:21:03Z` 开始，`2026-12-12T08:26:54Z` 结束，退出码 0，`verdict=PASS`。范围是正常重启后的待办处理，`unacked_redelivery_proven=false`。停机后 consumers 0、消息 0；停机期间入队 ready 200、consumers 0、messages 200，重启前订单 0。同一容器重启后订单 200，库库存和 Redis 库存都是 800，redeliver 0，死信 0。这不证明未确认消息重投。原先那次 S5 仍是 `INVALID`。

S6a 于 `2026-12-12T08:26:54Z` 开始，`2026-12-12T08:27:56Z` 结束，退出码 2。应用已被停掉，合成状态已复位，随后第一条 1000 行插入通过 `docker exec` 整段下发，Windows 以 `WinError 206` 拒绝，因为命令行过长。`SCENE_HOLD` 留在批次 `20261212T082654Z-s6a-timeout-batch-168820`。应用容器不在。订单 0，库库存 0，发件箱 0。Redis `appendonly` 仍是 `yes`。没有重跑。S6b 和 S6c 没有开始。全文仍不标已验证。
