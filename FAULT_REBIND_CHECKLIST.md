# P0 S4-S6 故障恢复最小目标绑定与核对清单（独立审查候选）

本候选仅将已复核的 S4–S6 故障恢复脚本（`p0v_fault_harness.py` @ `3e63eb5979228aa5377824430e27c36e785298f8`）及其依赖的基础隔离脚手架（`p0v_harness.py` @ `3fb57101` + `f3acf48d` Docker Desktop 绑定路径修复，`load_ids.py` @ `84b9e99e`）最小重绑定至全新的专用合成故障栈 `ve-p0v-fault-20261212`，并指向已通过 S2 三轮正式复测的固定业务版本 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`。

本候选**不修改任何业务代码、不调整任何验收门槛、不包含真实凭证或本机路径、不触发任何运行或派工**。

## 1. 目标环境选择与隔离说明

选择全新专用隔离栈 **`ve-p0v-fault-20261212`（容器前缀 `ve-p0vfault-*`）**，不复用任何既有栈：

- **不触碰 Fin**：`PROTECTED_SHARED = ("ve-mysql", "ve-redis", "ve-mq")` 与 `protected_mysql_id` 强校验原样保留；`load_ids.py` 与容器白名单拒绝一切非 `ve-p0vfault-*` 目标。
- **不触碰旧失败现场 `ve-p0v2-*`（`ve-p0v-20261212`）**：该现场处于 `SCENE_HOLD`，严禁读写或复用其容器、网络、卷或端口。
- **不触碰诊断栈与 S2 三轮 PASS 现场 `ve-p0vs2re-*`（`ve-p0v-s2re-20261212`）**：S4a/S5/S6a/S6c 会重置库表、写入合成订单/outbox 并启停专用 Redis 与 App 容器；若复用 `ve-p0vs2re-*` 会破坏 S2 三轮 PASS 留存状态，因此完全独立建栈。

## 2. 最小 1-to-1 目标重绑定对照表

| 绑定项 | 旧基线 (`3e63eb59` / `3fb57101`) | S2 复测栈 (`408ec994`, 仅对照) | 新故障专用栈（本候选） |
| :--- | :--- | :--- | :--- |
| `RUN_ID` / `p0v.run` 标签 | `ve-p0v-20261212` | `ve-p0v-s2re-20261212` | `ve-p0v-fault-20261212` |
| `P0_SHA` / 业务 JAR | `50c1161...` / `p0-50c1161.jar` | `a3f5c490...` / `p0-a3f5c490.jar` | `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` / `p0-a3f5c490.jar` |
| 隔离网络 | `ve-p0v2-net` | `ve-p0vs2re-net` | `ve-p0vfault-net` |
| 容器白名单 (`ALLOWED`) | `ve-p0v2-{mysql,redis,mq,probe,app}` | `ve-p0vs2re-{mysql,redis,mq,probe,app}` | `ve-p0vfault-{mysql,redis,mq,probe,app}` |
| 专用卷白名单 (`ALLOWED_VOLUMES`) | `ve-p0v2-20261212-{mysql,redis,mq}` | `ve-p0v-s2re-20261212-{mysql,redis,mq}` | `ve-p0v-fault-20261212-{mysql,redis,mq}` |
| MySQL 库名 (`DB`) | `voucher_p0v2` | `voucher_p0vs2re` | `voucher_p0vfault` |
| RabbitMQ vhost (`VHOST`) | `p0v2` | `p0vs2re` | `p0vfault` |
| 本机回环端口 (`HTTP` / `MQ_API`) | `127.0.0.1:18091` / `127.0.0.1:25683` | `127.0.0.1:18111` / `127.0.0.1:25723` | `127.0.0.1:18121` / `127.0.0.1:25733` |

## 3. 原样保留的守卫与安全范围边界

1. **真实路径隔离（`f3acf48d`）**：补丁基于已含 `p0v_harness_docker_desktop_bind_fix.patch` (`f3acf48d`) 的 `p0v_harness.py` 生成；`_host_bind_path` 与 `is_bind_source_allowed`（`resolve(strict=True)` + `samefile`）零改动。
2. **身份与哈希强钉死**：
   - `P0V_EXPECTED_STACK_IDENTITY_JSON` / `FILE` 必须由独立只读 `docker inspect` 产出全部 64-hex 容器 ID、网络 ID、镜像摘要与卷名。
   - 必须同时钉死 5 份文件 SHA-256：`P0V_EXPECTED_HARNESS_SHA256`、`P0V_EXPECTED_LOAD_IDS_SHA256`、`P0V_EXPECTED_COMPOSE_SHA256`、`P0V_EXPECTED_P0_JAR_SHA256`（须与已核验的 `p0-a3f5c490.jar` 一致），以及 `P0V_EXPECTED_FAULT_HARNESS_SHA256`。
3. **禁止清空队列与防污染**：保留 `assert_all_queues_empty`、禁止 `FLUSHDB`、`reset_state` 哨兵校验（`sentinel == RUN_ID and db == DB`）、以及变更后异常/中断自动落盘 `SCENE_HOLD`。
4. **S5 与 S6c 普通可靠性范围边界**：
   - S5 (`s5-restart`) 仅执行普通优雅停启 `docker stop <app_cid>` / `docker start <app_cid>`，证据口径保持 `evidence_scope = "normal_restart_backlog_recovery"`，不使用 `docker kill`/`SIGKILL` 或任何安全突破手段；不把缺失的红投计数当成 0。
   - S6c (`s6c-redis-outage`) 仅启停经 `verify_dedicated_redis_identity` 复核过的专用 `ve-p0vfault-redis` 容器，并在 `finally` 中仅恢复同一 `redis_cid`，绝不清除 `SCENE_HOLD`。

## 4. 独立审查入口与离线验证（供 Independent GPT 定点审）

1. **只读核对补丁**：审查 `p0-fault-binding.patch` 仅改动 `p0v_fault_harness.py`、`p0v_harness.py`、`load_ids.py` 三文件，且每对 `-`/`+` 行严格对应第 2 节 1-to-1 目标映射。
2. **离线补丁单测**（零 Docker / 零凭证）：
   ```bash
   python3 -m unittest -v test_fault_binding.py
   ```
3. **离线应用补丁后实模块校验**（先对基线 `p0v_harness.py` 应用 `f3acf48d` 的 `p0v_harness_docker_desktop_bind_fix.patch`，再应用 `p0-fault-binding.patch` 至独立副本目录）：
   ```bash
   FAULT_REVIEW_BASE_DIR=/path/to/base_with_f3acf48d \
   FAULT_REVIEW_PATCHED_DIR=/path/to/patched_fault_copy \
   python3 -m unittest -v test_fault_binding.py
   python3 -m unittest -v test_bind_mount_isolation.py /path/to/patched_fault_copy/p0v_harness.py
   ```

## 5. 审过后的执行前只读核对清单（尚未授权执行，勿提前操作 EE317）

仅在 Independent GPT 审过且获得正式执行裁决后，按以下顺序操作：

1. 在全新目录准备 `ve-p0v-fault-20261212` 专用 `compose.yml`（网络 `ve-p0vfault-net`、卷 `ve-p0v-fault-20261212-{mysql,redis,mq}`、容器 `ve-p0vfault-{mysql,redis,mq,probe}`、库 `voucher_p0vfault`、vhost `p0vfault`、回环端口 `18121`/`25733`），并放入已核验的 `p0-a3f5c490.jar`。
2. 对 `p0v_harness.py`（含 `f3acf48d`）、`p0v_fault_harness.py`（`3e63eb59`）、`load_ids.py`（`84b9e99e`）应用 `p0-fault-binding.patch`，运行第 4 节全部离线单测确认全绿。
3. 只读 `docker inspect` 采集新栈真实 64-hex ID、`protected_mysql_id` 与 5 份文件真实 SHA-256，执行 `p0v_harness.py preflight` 确认零告警 PASS 且 6 队列全空。
4. 按依赖顺序逐项执行并独立留档脱敏 JSON：
   - `s4a-intrabatch` -> `s4b-crossbatch`（S4b 依赖 S4a 完好后态）
   - `s5-restart`（普通停启积压恢复与逐单集合对账）
   - `s6a-timeout-batch` -> `s6b-refund-replay`（S6b 依赖 S6a 完好后态）
   - `s6c-redis-outage`（专用 Redis 临时停启与 `RedisRefundRelayTask` 恢复）
5. 任一场景非 PASS 或触发 `SCENE_HOLD` 立即停手，保留现场供独立复核。
