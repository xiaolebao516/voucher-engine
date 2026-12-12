# P0 S4-S6 新隔离故障栈（`ve-p0v-fault2-20261212`）绑定与核对清单

本候选在保留首轮 S4a `INVALID` 现场（`ve-p0v-fault-20261212` / `ve-p0vfault-*`，`SCENE_HOLD` 与 200 条队列消息原样不动）的前提下，一次性补齐全新隔离合成故障栈 **`ve-p0v-fault2-20261212`（容器前缀 `ve-p0vfault2-*`）** 的全套脚本绑定、脱敏 Compose 模板、强制实模块离线校验与前置门禁清单，并与已审过的 S4a 队列计数轮询补丁（`04fa36bce334cf393dec4d3c879d533273105815`）正交组合。

业务代码保持 `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf`（`p0-a3f5c490.jar`）零改动；不触碰 Fin、旧 S2 现场（`ve-p0v2-*`）、诊断栈、S2 三轮 PASS 栈（`ve-p0vs2re-*`）以及首轮故障 `INVALID` 现场（`ve-p0vfault-*`）。

## 1. 全套固定目标绑定表

| 绑定项 | 旧基线 (`3e63eb59` / `3fb57101`) | 已保留的首轮故障栈 (`f6ed03e`, HOLD) | 新故障专用栈（本候选） |
| :--- | :--- | :--- | :--- |
| `RUN_ID` / `p0v.run` / 哨兵 | `ve-p0v-20261212` | `ve-p0v-fault-20261212` | `ve-p0v-fault2-20261212` |
| `P0_SHA` / JAR | `50c1161...` / `p0-50c1161.jar` | `a3f5c490...` / `p0-a3f5c490.jar` | `a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf` / `p0-a3f5c490.jar` |
| 隔离网络 | `ve-p0v2-net` | `ve-p0vfault-net` | `ve-p0vfault2-net` |
| 容器白名单 (`ALLOWED`) | `ve-p0v2-{mysql,redis,mq,probe,app}` | `ve-p0vfault-{mysql,redis,mq,probe,app}` | `ve-p0vfault2-{mysql,redis,mq,probe,app}` |
| 专用卷白名单 (`ALLOWED_VOLUMES`) | `ve-p0v2-20261212-{mysql,redis,mq}` | `ve-p0v-fault-20261212-{mysql,redis,mq}` | `ve-p0v-fault2-20261212-{mysql,redis,mq}` |
| MySQL 库名 (`DB`) | `voucher_p0v2` | `voucher_p0vfault` | `voucher_p0vfault2` |
| RabbitMQ vhost (`VHOST`) | `p0v2` | `p0vfault` | `p0vfault2` |
| 本机回环端口 (`HTTP` / `MQ_API`) | `127.0.0.1:18091` / `127.0.0.1:25683` | `127.0.0.1:18121` / `127.0.0.1:25733` | `127.0.0.1:18131` / `127.0.0.1:25743` |

## 2. 建栈前必须补齐和独立核验的材料（不在云端猜测）

1. **回环端口占用**：云端无法访问 EE317，建栈前须先只读确认 `127.0.0.1:18131`（app）与 `127.0.0.1:25743`（RabbitMQ Management API）在 EE317 上空闲；若冲突须回报改端口并重新过审，不可私改。
2. **本地 `init.sql` 哨兵初始化脚本**：审查分支不含 EE317 本地 `init.sql`，须从既有已核验模板复制至全新 RUN 目录，且**仅**将库名改为 `voucher_p0vfault2`、将哨兵值改为 `ve-p0v-fault2-20261212`（其余表结构与初始数据零改动），并核验 `compose.yml`（由 `compose.fault2.template.yml` 复制）与 `init.sql` 只读挂载位于新 RUN 目录内。实际初始化文件必须提供脱敏差异及 SHA-256，核验 `p0v_sentinel(id=1,run_id=...)` 和预检所需表、权限后方可使用；模板注释不代表已完成。
3. **RabbitMQ 初始化交付缺失**：模板仅创建专用 vhost，空卷不会因此具备六条业务队列。必须补交经独立确认的专用拓扑初始化材料或正常应用声明流程（对应固定业务 SHA 的 `RabbitMqConfig.java`，仅新 vhost），包括交换机、绑定、六条 durable 队列及 TTL/DLX 参数。正式 S0 前只读核实拓扑和六条队列全空；不得借用或导入旧现场消息、旧身份或旧卷。未提供该材料前不得宣称可执行。
4. **独立实际身份**：确认新 Compose project 名、容器名、网络名、卷名及 RUN 真实路径均未占用或复用；`mysql`、`redis`、`rabbitmq` 服务别名仅解析到本栈，Fin 与所有旧栈不在网络成员内。新 RUN 位于固定干净业务 checkout 下、满足 `REPO = RUN.parents[1]`，不能以旧目录改名或复用 HOLD。实际容器、网络、卷、镜像、挂载及回环端口只在本机核实。

## 3. 补丁叠加顺序与强制离线回归（零 Docker / 零凭证）

在独立副本目录准备基线三文件（`p0v_harness.py` 先应用 `f3acf48d` 的 `p0v_harness_docker_desktop_bind_fix.patch`，`p0v_fault_harness.py` @ `3e63eb59`，`load_ids.py` @ `84b9e99e`），然后按顺序应用：
1. `p0-fault2-binding.patch`（作用于全部 3 个文件）
2. `p0-fault-s4a-seed-wait.patch`（`04fa36bc`，作用于 `p0v_fault_harness.py`）

三套离线校验必须全部通过且零 skip：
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

1. 完成第 2 节全部材料与建栈前只读核实、第 3 节 3 套强制离线回归。Windows 真实路径回归不得以跳过代替通过。
2. 在全新独立 RUN 目录放置 `compose.yml`、`init.sql`、`jars/p0-a3f5c490.jar` 及通过离线校验的 3 份脚本，仅在单独执行授权后准备新专用栈；拓扑初始化须采用第 2 节已独立确认的材料，不接触旧现场。
3. 独立只读 `docker inspect` 采集新栈全部 64-hex 容器/网络 ID、`protected_mysql_id`（Fin），并计算钉死全部 5 份文件 SHA-256（`p0v_harness.py`、`p0v_fault_harness.py`、`load_ids.py`、`compose.yml`、`p0-a3f5c490.jar`），JAR 必须等于 `6b4eb9230afb5c48919dd4128377391ff4b8c540e3cb890f07f0c74289515cb8`。额外记录实际 init.sql 与拓扑初始化材料哈希，不代替现有门禁。
4. 运行正式只读 S0：`p0v_harness.py preflight`，确认 `verdict=PASS`、MySQL 双 1（1/1）及 buffer pool 268435456、哨兵 `ve-p0v-fault2-20261212`、Fin 保护与 6 队列全空。
5. S0 PASS 后按序执行并留档脱敏报告：`s4a-intrabatch` -> `s4b-crossbatch` -> `s5-restart` -> `s6a-timeout-batch` -> `s6b-refund-replay` -> `s6c-redis-outage`；任一步非 PASS 或触发 `SCENE_HOLD` 立即停手并保留现场。
