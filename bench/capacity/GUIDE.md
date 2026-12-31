# Voucher Engine 隔离容量压测工具操作指南（教学可读版）

本目录提供一套**本地隔离、严格 fail-closed、你可直接看懂并独立运行**的三指标压测与全链路对账工具，基于已独立验真的 `_harness/run_bench_lean.py` 与 Java 开环发压器整理，不改变原有开环发压语义与验收门禁。

## 1. 文件清单

| 文件 | 作用 |
| --- | --- |
| `bench/capacity/run_capacity_bench.py` | **统一压测主入口**：启动本地隔离栈、调用 Java 发压器、采集指标、全链路逐单对账并生成 `SHA256SUMS.txt` |
| `bench/capacity/tools/OpenLoopLoadGen.java` | **Java 开环定频发压器**（与历史验真版本逐字节一致，按固定到达时刻发车，无协调遗漏） |
| `bench/capacity/tools/DrainBenchLauncher.java` | **纯排空启动包装器**：加载未改动应用并仅在本机 `127.0.0.1:18082` 暴露暂停/恢复消费控制口 |
| `bench/capacity/tools/NullHttpServer.java` | **空靶校准服务**：压测前可单独验证发压器本身不掉速 |
| `bench/capacity/test_run_capacity_bench_fail_closed.py` | **20 项严格 fail-closed 单元测试**：覆盖 6/9 队列解析、指标缺项、未发车、对账失败拦截、非本地目标拦截与 `--dry-run` |

---

## 2. 一次压测究竟经历了哪些步骤？

```mermaid
flowchart LR
    A["1. 本地安全与环境预检<br/>仅允许 127.0.0.1"] --> B["2. 启动隔离三件套与应用<br/>核验 MySQL 双1 / Redis AOF / 9 队列 durable"]
    B --> C["3. 独立券 JIT 预热<br/>确认预热对账 PASS"]
    C --> D["4. 按计划速率开环发压<br/>(pure-drain 为先暂停消费预装)"]
    D --> E["5. 同步采集指标<br/>HTTP P99 / MySQL 落库 / MQ 积压 / CPU"]
    E --> F["6. 停发压等待收敛<br/>记录 db_catchup 与 all_quiet"]
    F --> G["7. 逐单双向全链路对账<br/>订单/用户/16桶/Pending/9队列"]
    G --> H["8. 落盘原始证据与 SHA256SUMS<br/>销毁隔离容器"]
```

---

## 3. 最简运行命令（在 WSL2 / Linux 仓库根目录执行）

先打包当前代码（如已有最新 `target/voucher-engine-1.0.0.jar` 可跳过；`drain` 模式会自动离线解包依赖，无需额外命令）：
```bash
mvn -DskipTests package
```

### 查看帮助与零副作用预检（强烈建议每次先跑 `--dry-run`）
```bash
python3 bench/capacity/run_capacity_bench.py --help
python3 bench/capacity/run_capacity_bench.py --mode http --rates 30000 --out-dir /tmp/bench_http --dry-run
```
> `--dry-run` 只做参数校验、文件/Docker 预检与打印执行计划，**不启动任何容器、不写入任何文件**。

### 三种模式的一键入口
- **模式 A：HTTP 成功受理极限（默认 15s；`26,000` 为当前实测稳定 3/3 档，`30,000` 为边界探测档）**
```bash
python3 bench/capacity/run_capacity_bench.py --mode http --rates 26000,26000,26000 --duration 15 --out-dir /tmp/bench_http_26k
```
- **模式 B：正常开环持续落库极限（默认 30s）**
```bash
python3 bench/capacity/run_capacity_bench.py --mode sustained --rates 26000,26000,26000 --duration 30 --out-dir /tmp/bench_sust_26k
```
- **模式 C：纯 MQ 积压排空极限（0 新 HTTP，默认 50 万积压 × 3 轮）**
```bash
python3 bench/capacity/run_capacity_bench.py --mode drain --drain-backlog 500000 --drain-repeats 3 --out-dir /tmp/bench_drain_500k
```

> **安全边界**：脚本默认仅允许连接 `127.0.0.1` / `localhost` 的隔离容器网络；传入非本地 `--target-host` 会立即触发「安全拦截」并退出；默认禁止覆盖非空 `--out-dir`，不会删除历史证据。

---

## 4. 核心参数速查表

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `--mode` | *(必填)* | `http`（15s 受理）/ `sustained`（30s 持续落库）/ `drain`（纯 MQ 排空） |
| `--out-dir` | *(必填)* | 原始日志、对账文件、摘要与 `SHA256SUMS.txt` 输出目录（必须为空或不存在） |
| `--dry-run` | `false` | 仅预检并打印计划，零副作用 |
| `--rates` | `30000` | 计划发压速率（req/s），逗号分隔多轮或梯度（仅 `http`/`sustained`） |
| `--duration` | `0`（自动） | 单轮时长秒数；默认 `http=15s`，`sustained=30s` |
| `--drain-backlog` / `--drain-repeats` | `500000` / `3` | `drain` 模式预装消息条数与重复轮次 |
| `--warmup-rate` / `--warmup-sec` | `10000` / `6` | 独立预热券 JIT/连接池预热（6 万次请求，避免首轮冷启动尖峰） |
| `--loadgen-groups` × `--loadgen-sockets-per-group` | `16 × 128` | 开环并发通道总数（默认 2,048 条 Keep-Alive 连接） |
| `--rate-limit-enabled` | `false` | 主链路容量口径默认关闭限流（不改生产 `application.yml` 默认 `true`） |
| `--order-queue-shards` / `--consumer-concurrency` / `--consumer-batch-size` | `4` / `8` / `500` | Lean-MQ-MyBatis 标准 4 分片与消费批量参数 |

---

## 5. 必懂核心概念（看懂指标与报表）

1. **计划发压 QPS vs 实际成功受理 QPS**：
   - **计划发压 QPS**（`target_qps`）：你要求发压器每秒按固定时刻排班的请求数（`planned_slots = target_qps × duration`）。
   - **实际成功受理 QPS**（`accepted_in_window_qps`）：在发压时间窗口 `[t0, t0+duration)` 内，真正拿到 HTTP 200 且解析出合法数字订单号的请求数除以窗口秒数。两者差距大通常意味着限流、超时、服务过载或发压器掉速。
2. **dropped、未发车（`unissued_slots`）、调度延迟（`dispatch_delay_ms`）**：
   - **未发车（`unissued_slots`）**：排班时刻已过窗口末尾、发压器根本没来得及把请求发出去的槽位数（等价于开环发压的 dropped）。
   - **调度延迟（`dispatch_delay_ms = 实际开始写 socket 时刻 - 理论排班时刻`）**：衡量发压器自己准不准时。如果 `dispatch_delay_ms.p99 > 20ms`，说明发压器自身卡顿/线程不够，不能把锅扣到被测服务身上。
3. **HTTP P99 与 DB 窗口 TPS 怎么算**：
   - **HTTP P99**（`http_resp_ms.p99`）：从开始写请求到读完 HTTP 响应的 99 分位耗时（毫秒），不含发压器排队延迟；门禁 `<= 50ms`。
   - **DB 窗口 TPS**（`window_db_tps`）：在单调时钟 `CLOCK_MONOTONIC` 采集的 `tb_voucher_order(status=0)` 数量曲线上，用窗口起止时刻 `[w_start, w_end]` 线性插值求窗口内真正落库的新增订单数，再除以 `duration`。
4. **正常持续落库（指标 B）vs 纯 MQ 排空（指标 C）为什么不同**：
   - **持续落库**时，HTTP 受理、Redis Lua、MQ 发布确认、MQ 消费与 MySQL 双 1 写入在同一台机器上**同时发生并互相争抢 CPU/IO**，衡量真实在线流量下系统能否“边收边落、不积压”。
   - **纯排空**先停掉消费者、把 50 万条真实消息持久化进 MQ，再在 **0 新 HTTP 请求** 下开闸消费，专门测异步消费 + MySQL 落库后半段的纯吞吐能力。
5. **排空总均 TPS vs 10%–90% 稳态 TPS 为什么不一样**：
   - **总均 TPS**（`backlog_n / total_drain_sec`）包含刚启动拉取预热（0%–10%）与收尾长尾（90%–100%）的低谷期；
   - **10%–90% 稳态 TPS** 只取中间 80% 满载斜率 `(c90 - c10) / (t90 - t10)`，反映稳定排空期速率。两者必须同时报告，不能只挑高的说。
6. **Ready、Unacked、Pending、in-flight 分别是什么**：
   - **Ready**：已进 RabbitMQ 队列、等待消费者拉取的消息数。
   - **Unacked**：已被消费者拉出、正在处理、尚未发送 `basic.ack` 的消息数。
   - **Pending**：Redis `seckill:pending:{voucherId}` 中已预扣库存但尚未收到 Broker Publish Confirm 清理的订单凭据。
   - **in-flight**：正在 HTTP 链路在途或消费者正在执行 DB 落库事务的批次；四者全部归 0 才叫真正全尾收敛（`all_quiet`）。
7. **即使 TPS 很高也必须判无效的 7 条红线**：
   1. `unissued_slots > 0` 或 `written_total != planned_slots`（没发完计划单数）；
   2. `written_in_window / planned_slots < 99.9%` 或 `dispatch_delay_ms.p99 > 20ms`（发压器自身失真）；
   3. `uncertain_count > 0` 或 `failed_count > 0`（有超时/IO 异常/业务报错）；
   4. `accepted_in_window / planned_slots < 99.5%` 或 `http_resp_ms.p99 > 50ms`；
   5. 持续模式 `window_db_tps < 98% × accepted_in_window_qps` 或 `post_window_db_catchup_sec > 2.0s` 或 `mq_ready_mid_slope_per_sec > 500/s`（在悄悄积压，靠窗后补写）；
   6. 对账任一项失败（`missing_in_db != 0`、`extra_in_db != 0`、双边排序 SHA 不等、16 桶不守恒、Redis/DB 用户集不等、`db_non_zero_status_orders != 0`、`redis_pending != 0`）；
   7. RabbitMQ 9 条追踪队列任一条缺失、非 `durable=true`、字段缺失或 `ready/unacked != 0`。

---

## 6. 如何识别错误压测 & 自查结果是否可信

每次压测结束后，你可以用 4 条命令独立抽查输出目录（无需相信任何文字总结）：

```bash
# 1) 校验全部原始文件哈希未篡改
(cd /tmp/bench_sust_26k && sha256sum -c SHA256SUMS.txt)

# 2) 核对代码 SHA、JAR SHA、MySQL 双 1、Redis AOF 与 9 条持久化队列配置
cat /tmp/bench_sust_26k/env_manifest.json

# 3) 离线独立重算 HTTP 回执与 MySQL 原始导出的逐单双向一致性（两条 SHA 必须完全相等！）
sha256sum /tmp/bench_sust_26k/*_http_pairs_sorted.tsv /tmp/bench_sust_26k/*_db_pairs_sorted.tsv
sha256sum /tmp/bench_sust_26k/*_redis_users_sorted.tsv /tmp/bench_sust_26k/*_db_users_sorted.tsv

# 4) 检查最终综合判定与失败原因（若任一轮 fail_reasons 非空或 all_passed != true，脚本退出码必为非 0）
python3 -c "import json; s=json.load(open('/tmp/bench_sust_26k/summary.json')); print('all_passed=', s['all_passed'], [(r['tag'], r['passed'], r['fail_reasons']) for r in s['runs']])"
```

## 7. 真实运行输出示例（基于可靠收尾版 `9ea5b94` / 工具 `aec33c4` 实测）

### 示例一：模式 B（持续落库 26k × 30s × 3，3/3 PASS）
```text
[1/7] 启动隔离网络与 MySQL 8.0（双 1）/ Redis 7（AOF）/ RabbitMQ 3.13 ...
[2/7] 启动 Voucher Engine 被测应用并核验全部 9 条持久化队列 ...
[3/7] 执行 JIT 预热（10000 req/s × 6s）...
      预热通过: acc_qps=9997.5, db_tps=9805.54
[4/7] 开始正式压测（模式=sustained）...
[轮次结果] sustained_1_r26000 -> PASS | acc_qps=25993.13 disp_p99=0.15ms http_p99=28.19ms | db_win=25827.52 catchup=0.649s all_quiet=7.746s | recon=True
[轮次结果] sustained_2_r26000 -> PASS | acc_qps=25991.37 disp_p99=0.14ms http_p99=26.13ms | db_win=25843.25 catchup=0.849s all_quiet=6.143s | recon=True
[轮次结果] sustained_3_r26000 -> PASS | acc_qps=25999.47 disp_p99=0.15ms http_p99=30.63ms | db_win=25795.14 catchup=1.301s all_quiet=5.684s | recon=True
[7/7] 原始证据已落盘: .../sust_26k_3x（共 46 文件，校验清单 SHA256SUMS.txt），总体结论=PASS
```
对应实测自查核验（`sustained_1_r26000`，780,000 单双向与用户集合哈希逐字节相等）：
```text
SHA256SUMS.txt: 46/46 OK
http_pairs_sorted == db_pairs_sorted : 2069c01497654739eea69c54060a4ba56ca3f2f47106e4faa7100b677a7d2981
redis_users_sorted == db_users_sorted: 3440431fb4953ffa3e9c1cab6dad10f87492d7e1f68e987903960928b3b86e5a
```

### 示例二：模式 C（纯 MQ 排空 50 万 × 3，3/3 PASS）
```text
[轮次结果] pure_drain_r1_n500000 -> PASS | N=500000 total=5.5427s total_tps=90208.74 steady_10_90_tps=95813.57 | recon=True
[轮次结果] pure_drain_r2_n500000 -> PASS | N=500000 total=5.2004s total_tps=96146.45 steady_10_90_tps=103374.22 | recon=True
[轮次结果] pure_drain_r3_n500000 -> PASS | N=500000 total=6.0327s total_tps=82881.63 steady_10_90_tps=91896.79 | recon=True
```

### 示例三：如何看懂 FAIL 输出（真实 fail-closed 拦截记录）
- **延迟超门禁（对账仍通过但必须判 FAIL）**：`[轮次结果] http-burst_3_r30000 -> FAIL (HTTP 响应 P99=53.92ms > 50.0ms) | ... | recon=True`
- **发压器调度失真（即使 HTTP P99 < 50ms 也判 FAIL）**：`[轮次结果] http-burst_3_r30000 -> FAIL (发压器调度延迟 P99=78.24ms > 20.0ms) | ... | http_p99=45.2ms | recon=True`
- **MQ 观测未清零（预热阶段即直接中止，绝不带病发压）**：当 WSL2 时钟回拨导致 RabbitMQ Management API `unacked` 冻结非 0 时，脚本立即抛出 `RuntimeError: 预热对账失败，中止正式压测` 并退出非 0。
