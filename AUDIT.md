# P0 压测与验收评审分支审计说明

这是独立评审分支，只放压测/验收工具与审计说明。业务代码、默认分支、历史结果、实跑凭据和本地运行产物都不在这里。本分支文件未被用于直接运行任何实验。

---

## 1. 实跑身份与历史基线

- 运行目录：`runs/p0-verify-20261211`
- 运行标记：`ve-p0v-20261211`
- P0 固定源码：`perf/p0-batch-consumer`，`50c1161a1de792558b82577b7520551d72c91d63`
- 历史基线：`main`，`86dbf35e314dcd4e128261acd76de47263ad03f4`
- 实际压测客户端：`load_ids.py`（仅接受容器网络目标 `ve-p0v-app:8081`；同目录历史 `load_ids.js` 不参与、不上传）
- 本分支故意不包含现场 `compose.yml`（含本机口令）；`compose.example.yml` 与 `env.example` 仅为脱敏示例，不代表现场实跑配置。

---

## 2. 隔离护栏与退出码契约（S0–S2 复审修订版）

1. **严格只读预检（`preflight`）**：
   - 不调用 `docker compose up`、不创建或启动容器、不执行 `SET GLOBAL`；
   - 只读绑定并核验：受保护外部服务（`P0V_PROTECTED_MYSQL` / `P0V_PROTECTED_MYSQL_PORT`）、禁止共享容器（`ve-mysql` / `ve-redis` / `ve-mq`）、隔离容器（`ve-p0v-mysql` / `ve-p0v-redis` / `ve-p0v-mq` / `ve-p0v-probe` 及存在时的 `ve-p0v-app`）的 **容器 ID**、**`p0v.run` 标签**、**镜像（`Config.Image` + `RepoTags` 严格匹配，不符即拒绝）**、**网络（仅 `ve-p0v-net` 且无白名单外容器）**、**卷与挂载（命名卷含 `p0v`、绑定挂载限运行目录内）**；
   - 实证本地运行脚本 `p0v_harness.py`、宿主机与容器内 `load_ids.py`（字节一致）、JAR 及 `compose.yml` 的 SHA-256 哈希（支持环境变量强制锁定预期哈希）。
2. **禁止靠清空队列通过**：
   - 已删除 `purge_queues()`；预检与每次重置前均核验全部 6 个队列（`order.create.queue`、`order.dlq.queue`、`order.timeout.dlq`、`order.delay.queue`、`order.retry.5s.queue`、`order.retry.30s.queue`）为空且 `durable=true`，非空则保留现场写 `SCENE_HOLD` 并退出 `2`。
3. **全入口门禁与退出码**：
   - `0`：仅 `PASS`；
   - `2`：`HOLD` / `FAIL` / `MISMATCH` / 触发停止条件；
   - `3`：`REFUSED`（护栏、预检、身份、镜像、哈希、参数或禁用子命令拒绝）；
   - `4`：`INVALID`（如零订单或无确认单号）。
   - 任何入口先验 `SCENE_HOLD`；所有执行入口先跑完整只读 `verify_preflight()`。
4. **独立不覆盖批次目录**：
   - 每次执行写入全新 `batches/<batch_id>/{results,logs,ledgers}`，`write_json()` 默认拒绝覆盖已有文件。

---

## 3. 相对 `6198be96c4d13d7394d3df19ba350b5d08414ba7` 的逐文件变化（响应独立 Chat 首轮复核）

1. **`load_ids.py`**：
   - 合并分类与单号提取为 `classify_and_extract()`，确保只有实际提取到纯数字订单号的 HTTP 200 才计为 `success`（强保证 `http_cats.success == confirmed_ids`）；
   - 修复错误分类漏项：`503` 映射为 `http_503`，缺订单号 200 记 `success_no_id`，`"待确认"` 记 `uncertain_body`，其他未识别 200 记 `unclassified_200`，以上连同 `err_*`、`http_*` 全部计入 `error_breakdown`/`error_total` 并写入 `uncertain` 账本；
   - `429` 独立记为 `rate_limited` 并汇总 `rate_limited_total`（供 harness 在关限流场景下单列为异常）；
   - CLI 参数解析收拢至 `parse_config()`/`main()`，支持离线单元测试导入，运行时 CLI 与 `ve-p0v-app:8081` 硬锁不变。
2. **`p0v_harness.py`**：
   - 去除 `preflight` 中的 `compose_up()` 与 `SET GLOBAL`，改为严格只读 `bind_stack_readonly()` + `verify_runtime_hashes()` + `verify_preflight()`；
   - 修复 L147 镜像核验 `pass` 漏洞：新增 `verify_container_image()` 严格比对 `Config.Image` 与 `RepoTags`，新增 `verify_container_network_and_mounts()` 与 `verify_isolated_network_members()`；
   - 删除 `purge_queues()`，新增 `all_queues_state()` / `assert_all_queues_empty()` 覆盖全部 6 个队列，非空即保留现场写 `SCENE_HOLD`；
   - 新增独立不可覆盖批次目录 `init_batch()` 与防覆盖 `write_json()`；
   - 全部入口统一检查 `SCENE_HOLD`、完整预检、持久化与严格非零退出码（`0`/`2`/`3`/`4`）；
   - S1/S2 新增：正样本与 `success == confirmed_ids` 门禁、`verify_buckets_per_order()` 逐单证明首选桶与实际落库桶及 16 桶逐桶库存差、`inspect_fallback_path()` 基于固定 P0 `OrderCreateConsumer.java`（L144–153、L169–316）真实契约区分 `batch_fallback_path` 与异常逐单回退、`verify_redis_db_user_set()` 精确集合差核验、全 6 队列空检、零死锁门禁、`429` 异常门禁、`drain_sec_is_estimate` 与 `multiplier_comparable` 及 `tx_per_order_approx` 显式标注；
   - `fault-mixed` / `fault-kill` / `fault-refund` 在本 S0–S2 复审版中显式禁用（退出码 `3`），待 S4–S6 单独修订复审后再启用。
3. **`P0_REMAINING_ACCEPTANCE_PLAN.md`**：
   - 收敛为 S0–S2 独立复审版（移除可选 `c32`、不重测旧版长窗口、不启 P1/P2），并在第 7 节单列基于实读 `OrderCreateConsumer.java` 契约的 S4–S6 修订清单。
