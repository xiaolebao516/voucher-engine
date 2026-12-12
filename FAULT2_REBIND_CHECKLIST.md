# S4–S6 新隔离合成栈 (`ve-p0v-fault2-20261212`) 绑定、初始化材料与核对清单

本分支基于已确认的 `04fa36bce334cf393dec4d3c879d533273105815`（S4a 队列计数等待）及 `543c9384d79deafbb01d2055a3b19c05567251e9`（三脚本绑定与 Compose/测试复核通过），并按乐宝 15:05 方案 A 明确裁决将新隔离合成 MySQL 对齐旧已验配置（仅容器内 `root`、不映射宿主机端口、零新增 `GRANT`），以及按乐宝 Redis 差异裁决固定 `ve-p0vfault2-redis` 启动参数（`appendonly yes`、`maxmemory 256mb`、`maxmemory-policy noeviction`）与 S6c 生效值前置门禁，用于在不触碰、不清理保留的 S4a `INVALID` 现场（`ve-p0v-fault-20261212`）的前提下，在全新隔离栈完成 S0 与 S4a–S6c 复测（若 S4a–S6b 已独立完成则保留其结果，仅补跑同口径 S6c）。

## 1. 全套固定目标绑定（与旧现场、S2re、保留 S4a INVALID、Fin 彻底隔离）

| 绑定项 | 旧基线 (`3e63eb59`) | 保留的 S4a INVALID 栈 (`fault`) | 新隔离合成栈 (`fault2`) |
| --- | --- | --- | --- |
| `RUN_ID` / 哨兵 / `p0v.run` 标签 | `ve-p0v-20261212` | `ve-p0v-fault-20261212` | `ve-p0v-fault2-20261212` |
| 业务固定 SHA (`P0_SHA`) | `50c1161a1de792558b82577b7520551d72c91d63` | `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` | `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` |
| 固定 JAR | `jars/p0-50c1161.jar` | `jars/p0-a3f5c490.jar` | `jars/p0-a3f5c490.jar` |
| 隔离网络 (`ISOLATED_NETWORK`) | `ve-p0v2-net` | `ve-p0vfault-net` | `ve-p0vfault2-net` |
| 容器命名 | `ve-p0v2-{mysql,redis,mq,probe,app}` | `ve-p0vfault-{mysql,redis,mq,probe,app}` | `ve-p0vfault2-{mysql,redis,mq,probe,app}` |
| 命名卷 | `ve-p0v2-20261212-{mysql,redis,mq}` | `ve-p0v-fault-20261212-{mysql,redis,mq}` | `ve-p0v-fault2-20261212-{mysql,redis,mq}` |
| 数据库 (`DB`) | `voucher_p0v2` | `voucher_p0vfault` | `voucher_p0vfault2` |
| RabbitMQ vhost (`VHOST`) | `p0v2` | `p0vfault` | `p0vfault2` |
| 本机回环端口 (`HTTP` / `MQ_API`) | `127.0.0.1:18091` / `127.0.0.1:25683` | `127.0.0.1:18121` / `127.0.0.1:25733` | `127.0.0.1:18131` / `127.0.0.1:25743` |

## 2. 建栈前初始化材料与本机只读核验（脱敏固定，不在云端猜测）

1. **回环端口占用与 MySQL 不对外映射**：云端无法访问 EE317，建栈前须先只读确认 `127.0.0.1:18131`（app）与 `127.0.0.1:25743`（RabbitMQ Management API）在 EE317 上空闲；若冲突须回报改端口并重新过审，不可私改。`ve-p0vfault2-mysql`（3306）与 `ve-p0vfault2-redis`（6379）**不映射任何宿主机端口**、不对外开放；原测试脚本 `p0v_harness.py` 通过 `docker exec ve-p0vfault2-mysql mysql ...` 访问，应用容器 `ve-p0vfault2-app` 通过隔离桥接网络 `ve-p0vfault2-net` 内服务别名 `mysql:3306` 访问，均不依赖宿主机 MySQL 端口。
2. **脱敏固定的 `init.sql`（库、哨兵、8 张表与权限）**：
   - 直接复用本分支固定的 [`init.fault2.sql`](./init.fault2.sql) 复制为新 RUN 目录下的 `./init.sql`（只读挂载到 `/docker-entrypoint-initdb.d/01-init.sql:ro`），**零改动、零凭据**。
   - **SHA-256（LF）**：`6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`；相对已审基线 `4909a4a0/init.sql`（SHA-256 `4898616d9e9bd47008319647943cf5f247da4023aa3d0d559681ef34e70f5913`）**仅 2 行差异**：第 1 行注释更新为 `ve-p0v-fault2-20261212, database voucher_p0vfault2.`，第 77 行哨兵更新为 `INSERT INTO p0v_sentinel (id, run_id) VALUES (1, 've-p0v-fault2-20261212');`。
   - **包含全部 8 张表与种子行**：`tb_voucher`（含 `id=1` 合成假券）、`tb_voucher_stock_bucket`（`CHECK (stock >= 0)`）、`tb_voucher_order`（`uk_user_voucher`；P0 覆盖索引 `idx_status_create_time` 仍由 `p0v_harness.py` `ensure_index(True)` 管理）、`tb_mq_consume_log`（`idx_create_time`）、`tb_local_message`（`uk_biz` / `idx_status_next_retry` / `idx_status_update_time`）、`p0v_sentinel(id=1, run_id='ve-p0v-fault2-20261212')`、`p0v_http_ok`、`p0v_uncertain_user`。
   - **MySQL 8.0 权限核验（按乐宝 15:05 方案 A 裁决）**：固定 SQL 本身不创建用户、不授权。`compose.fault2.template.yml` 对齐旧已验受控配置 `4909a4a0/compose.example.yml`，仅设置 `MYSQL_DATABASE=voucher_p0vfault2` 与 `MYSQL_ROOT_PASSWORD=${P0V_MYSQL_PASSWORD}`（不设 `MYSQL_USER`/`MYSQL_PASSWORD`、不映射宿主机端口），**仅限此次 EE317 新建的一次性隔离合成库 `ve-p0vfault2-mysql` 使用自身容器内 `root`**（本地 `P0V_MYSQL_USER=root`）。**严禁执行任何新增 `GRANT`、严禁放大任何既有账号权限、严禁触碰旧库/旧现场或 Fin。** 建栈后只读核验：`docker inspect` 确认 `ve-p0vfault2-mysql` 无宿主机端口映射；脱敏 `SHOW GRANTS` 与既有 5 台合成库同口径且 `INNODB_METRICS`/`PROCESSLIST` 可用；`SELECT run_id FROM p0v_sentinel WHERE id=1` 返回 `ve-p0v-fault2-20261212`、`SELECT DATABASE()` 返回 `voucher_p0vfault2` 且 8 张表完整存在。
3. **新 vhost (`p0vfault2`) 六条业务队列的正常应用声明与空队列验证（对应 `a3f5c490` `RabbitMqConfig.java`，与 `1c42ea4` S0 PASS 同路径）**：
   - 不导入任何旧卷、旧消息或手工伪造定义；拉起 `ve-p0vfault2-{mysql,redis,mq,probe}` 且 MySQL/RabbitMQ 就绪后，在 `ve-p0vfault2-net` 上以固定 JAR `jars/p0-a3f5c490.jar`（SHA-256 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`）和固定 P0 参数启动 `ve-p0vfault2-app`（仅连本栈 `mysql:3306/voucher_p0vfault2`、`redis:6379`、`rabbitmq:5672/p0vfault2`、`--seckill.rate-limit.enabled=false`、`concurrency=4`、`batch-size=250`、`prefetch=500`、`receive-timeout-ms=10`）。
   - Spring AMQP `RabbitAdmin` 按固定业务代码 `RabbitMqConfig.java`（`a3f5c490`）在新 vhost `p0vfault2` 自动声明：
     - 4 个持久化直连交换机（`durable=true, auto_delete=false`）：`order.direct.exchange`、`order.delay.exchange`、`order.dlx.exchange`、`order.retry.exchange`；
     - 6 条持久化队列（`durable=true`）及精确参数与绑定：
       1. `order.create.queue`（绑定 `order.direct.exchange` / `order.create`；`x-dead-letter-exchange=order.dlx.exchange`, `x-dead-letter-routing-key=order.dlq`）；
       2. `order.delay.queue`（绑定 `order.delay.exchange` / `order.delay`；`x-message-ttl=900000`, `x-dead-letter-exchange=order.dlx.exchange`, `x-dead-letter-routing-key=order.timeout`）；
       3. `order.timeout.dlq`（绑定 `order.dlx.exchange` / `order.timeout`）；
       4. `order.retry.5s.queue`（绑定 `order.retry.exchange` / `order.retry.5s`；`x-message-ttl=5000`, `x-dead-letter-exchange=order.direct.exchange`, `x-dead-letter-routing-key=order.create`）；
       5. `order.retry.30s.queue`（绑定 `order.retry.exchange` / `order.retry.30s`；`x-message-ttl=30000`, `x-dead-letter-exchange=order.direct.exchange`, `x-dead-letter-routing-key=order.create`）；
       6. `order.dlq.queue`（绑定 `order.dlx.exchange` / `order.dlq`）。
   - 正式 S0 前只读调用本栈 Management API（`/api/vhosts`、`/api/exchanges/p0vfault2`、`/api/queues/p0vfault2`、`/api/bindings/p0vfault2`）核实：仅使用 `p0vfault2`、上述 4 个业务交换机/6 队列/6 个业务显式绑定与 TTL/DLX 参数完全匹配（RabbitMQ 内建交换机及默认绑定不计入业务数量）、全部 6 条队列 `durable=true` 且 `messages=0 / messages_ready=0 / messages_unacknowledged=0`、`order.create.queue` 为 `consumers=4` 且手动 ACK。
4. **独立实际身份**：确认新 Compose project 名（`ve-p0v-fault2-20261212`）、容器名、网络名、卷名及 RUN 真实路径均未占用或复用；`mysql`、`redis`、`rabbitmq` 服务别名仅解析到本栈，Fin 与所有旧栈不在网络成员内。新 RUN 位于固定干净业务 checkout 下、满足 `REPO = RUN.parents[1]`，不能以旧目录改名或复用 HOLD。实际容器、网络、卷、镜像、挂载及回环端口只在本机核实。
5. **Redis 启动参数固定与 S6c 生效值前置门禁（按乐宝裁决，仅补跑 S6c、保留 S4a–S6b 独立结果）**：
   - `compose.fault2.template.yml` 对齐旧已验配置 `4909a4a0/compose.example.yml`，为 `ve-p0vfault2-redis` 固定 `command: redis-server --appendonly yes --maxmemory 256mb --maxmemory-policy noeviction`（不映射宿主机 `6379` 端口，不改业务、权限、端口或其他环境）。
   - **S6c 强制前置门禁**：执行 `s6c-redis-outage` 前必须只读核实 `ve-p0vfault2-redis` 实际生效运行时值，确认 `redis-cli CONFIG GET appendonly` 为 `yes`、`CONFIG GET maxmemory` 为 `268435456`（256 MiB）、`CONFIG GET maxmemory-policy` 为 `noeviction`；任一项不符立即拒跑，不得以默认 `appendonly=no` / `maxmemory=0` 替代。
   - **补跑边界**：不中断正在运行的 S4a–S6b 场景，保留其独立结果与既有证据；仅在应用上述 Redis 配置修正、更新 `compose.yml` 哈希及新 Redis 容器身份钉死、且通过上述生效值门禁后，补跑同口径 `s6c-redis-outage`。

## 3. 补丁叠加顺序与强制离线回归（零 Docker / 零凭证）

在 `f3acf48d` + `3e63eb59` 基准三脚本副本上，按以下顺序叠加：
1. `git apply p0-fault2-binding.patch`（作用于 `p0v_harness.py`、`p0v_fault_harness.py`、`load_ids.py`）
2. `git apply p0-fault-s4a-seed-wait.patch`（来自 `04fa36bce334cf393dec4d3c879d533273105815`，作用于 `p0v_fault_harness.py`）

随后强制运行全部 3 套离线回归（不可跳过）：
```bash
FAULT2_REVIEW_BASE_DIR=/path/to/base_with_f3acf48d \
FAULT2_REVIEW_PATCHED_DIR=/path/to/patched_fault2_copy \
FAULT2_REVIEW_SEED_PATCH=/path/to/fixed_04fa36b/p0-fault-s4a-seed-wait.patch \
python3 -m unittest -v test_fault2_binding.py

S4A_SEED_WAIT_PATCHED_DIR=/path/to/patched_fault2_copy \
python3 -m unittest -v test_s4a_seed_wait.py

python3 /path/to/test_bind_mount_isolation.py /path/to/patched_fault2_copy/p0v_harness.py
```

## 4. 审过且获单独执行授权后的现场顺序（本轮严禁操作 EE317）

1. 完成第 2 节全部材料核验（含 `init.fault2.sql` SHA-256 比对、端口空闲确认）与第 3 节 3 套强制离线回归。Windows 真实路径回归不得以跳过代替通过。
2. 在全新独立 RUN 目录放置 `compose.yml`（由 `compose.fault2.template.yml` 复制）、`init.sql`（由 `init.fault2.sql` 复制，校验 SHA-256）、`jars/p0-a3f5c490.jar` 及通过离线校验的 3 份脚本；拉起 `ve-p0vfault2-{mysql,redis,mq,probe}`，按第 2 节只读核实容器内 `root` 权限与无宿主机 MySQL 端口映射、独立固定新栈身份及文件哈希后，再按已审正常启动路径启动 `ve-p0vfault2-app` 声明新 vhost `p0vfault2` 的 4 交换机/6 队列/6 绑定并只读核实全空（空队列核查不替代正式 S0）。
3. 独立只读 `docker inspect` 采集新栈全部 64-hex 容器/网络 ID、`protected_mysql_id`（Fin），并计算钉死全部 5 份文件 SHA-256（`p0v_harness.py`、`p0v_fault_harness.py`、`load_ids.py`、`compose.yml`、`p0-a3f5c490.jar`），JAR 必须等于 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`。额外记录实际 `init.sql` SHA-256（`6e903e0dfd09de9bb9992531415ae8a3087a4691908d9825adfd555a626dcb24`）及新 vhost 拓扑只读快照，不代替现有门禁。
4. 运行正式只读 S0：`p0v_harness.py preflight`，确认 `verdict=PASS`、MySQL 双 1（1/1）及 buffer pool `268435456`、哨兵 `ve-p0v-fault2-20261212`、Fin 保护、6 队列全空，以及 Redis 实际生效值 `appendonly=yes`、`maxmemory=268435456`、`maxmemory-policy=noeviction`（S6c 强制前置门禁）。
5. S0 PASS 后按序执行并留档脱敏报告：`s4a-intrabatch` -> `s4b-crossbatch` -> `s5-restart` -> `s6a-timeout-batch` -> `s6b-refund-replay` -> `s6c-redis-outage`；任一步非 PASS 或触发 `SCENE_HOLD` 立即停手并保留现场。若 S4a–S6b 已在 `fault2` 独立完成，保留其结果且不中断在跑场景，待 S4a–S6b 结束后仅更新 `compose.yml` 中 `redis` 服务、重新采集并钉死新 `compose.yml` SHA-256 与新 `ve-p0vfault2-redis` 容器 ID、复核 Redis 生效值门禁（`appendonly=yes`、`maxmemory=268435456`、`maxmemory-policy=noeviction`）与正式只读预检后，只补跑 `s6c-redis-outage`。
