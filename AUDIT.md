# P0 普通下单压测工具评审副本

这是独立评审分支，只放本次实际使用的压测工具和审计所需要的说明。业务代码、默认分支、历史结果和本地运行产物都不在这里。本文件描述的副本没有被拿来重新压测。

实跑脚本仍在本地 `runs/p0-verify-20261211/`，没有被这次上传改动。

## 实跑身份

- 运行目录：`runs/p0-verify-20261211`
- 运行标记：`ve-p0v-20261211`
- P0 副本：`perf/p0-batch-consumer`，`50c1161a1de792558b82577b7520551d72c91d63`
- 基线：只读工作区的 `main`，`86dbf35e314dcd4e128261acd76de47263ad03f4`
- 实际压测客户端是 `load_ids.py`。同目录的 `load_ids.js` 没有参与这次测量，因此不上传。

## 文件

| 文件 | 和实跑文件的关系 |
| --- | --- |
| `load_ids.py` | 字节相同。SHA-256 `449A7A69DC2F205190191931AC50E1B72F4AB2F7440D08C746FD8804EB230250` |
| `init.sql` | 字节相同。只有隔离库表结构和一条假券，没有订单或用户数据 |
| `rabbitmq.conf` | 字节相同。全文只有 `loopback_users = none` |
| `p0v_harness.py` | 逻辑护栏保留，凭据和本机路径已换成环境变量。实跑文件 SHA-256 `C27256336A1479FDF8059D4D1B089D51A477B7F94D3492F6D2AAEB17012DEC6E`。本分支副本 SHA-256 `C7024B3834A8BCDE69CB2678092B59513052E6A999C1EFA01E09D924E8755664` |
| `env.example` | 新文件。只有占位值，不是实跑取值 |
| `compose.example.yml` | 新文件。实跑用的是同目录 `compose.yml`，因为含有本机口令，没有上传 |
| `AUDIT.md` | 新文件 |

`p0v_harness.py` 里的 `/root/.m2` 是 Maven 镜像里的缓存目录挂载，不是口令。

## 和实跑 `p0v_harness.py` 的差异

只改了下面这些。消费者数量、批大小、并发阶梯、库存、测量窗口、队列名、容器名、库名、vhost 和拒绝条件没有改。

1. 文件头注明这是评审副本。
2. 增加 `base64` 导入，以及 `env_required`、`base_repo`、`mq_auth_header`。
3. 删除未使用的本机 Python 路径常量。
4. 基线工作区路径不再写死，改读 `P0V_BASE_REPO`。缺少变量时直接拒绝。
5. MySQL 客户端的用户名和口令改读 `P0V_MYSQL_USER`、`P0V_MYSQL_PASSWORD`。
6. 两处 RabbitMQ 管理接口的 Basic 认证头改由 `P0V_RABBIT_USER`、`P0V_RABBIT_PASSWORD` 在运行时生成。实跑脚本里是写死的认证头。
7. 注释不再写出 broker 用户名。
8. `test_env()` 和 `app_cmd()` 里的数据源、RabbitMQ 用户名和口令改读上述环境变量。
9. 受保护的外部 MySQL 容器名和端口改读 `P0V_PROTECTED_MYSQL`、`P0V_PROTECTED_MYSQL_PORT`。实跑脚本写死了本机另一个服务的容器名和发布端口。
10. 预检说明不再引用那个本机端口。

`load_ids.py` 没有差异。它只接受容器网络上的 `ve-p0v-app:8081`，其他目标直接退出。用户号来自 `50000000` 和 `70000000000` 两段合成区间，用来铺开或打中库存桶；分支里没有实跑产生的订单号或用户号文件。

## `compose.example.yml` 和实跑 `compose.yml` 的差异

- 文件名不同。`p0v_harness.py` 仍然打开 `compose.yml`，而这个分支故意不包含 `compose.yml`。
- MySQL 镜像要求的 `MYSQL_ROOT_PASSWORD` 取值改为 `${P0V_MYSQL_PASSWORD}`。这是镜像自己的变量名，文件里没有口令值。
- 健康检查改为使用 `P0V_MYSQL_USER` 和 `P0V_MYSQL_PASSWORD`。实跑健康检查把本机用户名和口令写在命令里。
- `RABBITMQ_DEFAULT_USER` 和 `RABBITMQ_DEFAULT_PASS` 改为对应的环境变量。
- 容器名、回环端口、库名 `voucher_p0v`、vhost `p0v`、卷名和 `innodb_flush_log_at_trx_commit=1`、`sync_binlog=1` 与实跑一致。

## 隔离护栏

- 只允许操作带 `p0v.run=ve-p0v-20261211` 的 `ve-p0v-mysql`、`ve-p0v-redis`、`ve-p0v-mq`、`ve-p0v-app`、`ve-p0v-probe`。
- `dexec` 拒绝允许名单以外的容器。
- 发现共享名 `ve-mysql`、`ve-redis`、`ve-mq` 已经存在就拒绝继续。
- 外部受保护的 MySQL 必须仍在运行，并且发布端口与环境变量一致，否则拒绝继续。
- 变更类 SQL 先核对 `p0v_sentinel.run_id` 和 `DATABASE()`，不是 `voucher_p0v` 上的本次标记就拒绝。
- 压测客户端拒绝 `ve-p0v-app:8081` 以外的目标。
- 脚本不会按 Java 进程名结束进程，也不会调用仓库里的旧 `bench/*.py`。

## 危险操作

这些操作仍然写在 `p0v_harness.py` 里。这次上传不执行它们。它们只应作用于上面的隔离栈；打不中隔离条件时脚本会拒绝或把故障记为 invalid，不能拿压完后的补停代替在途故障。

- `reset_state` 会清空 `tb_voucher_order`、`tb_mq_consume_log`、`tb_local_message`、`p0v_http_ok`、`p0v_uncertain_user`，并重写本次券的库存桶。清空前要求队列空闲，而且变更语句还要过哨兵检查。
- `purge_queues` 只清 vhost `p0v` 里列出的六个订单队列。
- `ensure_index` 只在 `voucher_p0v.tb_voucher_order` 上添加或删除 `idx_status_create_time`。
- `stop_app` 只有在 `ve-p0v-app` 带有本次标签时才执行 `docker rm -f ve-p0v-app`，否则拒绝。
- `fault_kill` 只有在压测进程仍在跑、队列里同时有 ready 或 unacked、并且已经有订单落库时，才对 `ve-p0v-app` 发送 `docker kill --signal=KILL`。窗口没打中就返回 invalid，并且不杀容器。
- `fault_refund_and_redis` 的断连部分只有在观察到 Redis 退款消息既有已发送又有超过 1000 条待发送时，才 `docker stop ve-p0v-redis`。没打中窗口就不停 Redis。退款重放只把已发送记录改回待发送，和断连是分开的路径。

## 没有放进分支的内容

账号和口令的实取值、认证头、本机路径、外部服务的真实容器名和端口、实跑订单号和用户号、原始日志、结果 JSON、JAR、Maven 缓存、基线源码归档、数据库数据文件，以及历史 `bench/results`。

## 评审分支观测与客户端修复说明（相对 `4909a4a0d0032ce1d053af8729701294af3870f7`）

以下改动仅限本评审分支的压测工具（`load_ids.py`、`p0v_harness.py`），**不改动任何业务代码、MQ 持久化配置或默认运行时参数**，也不包含现场 `compose.yml`：

1. **`load_ids.py`**：
   - `read_response()` 为 body/chunk 读取补齐 `15s` 超时，并解析 `Connection` 响应头返回 `should_close`；默认在收到 `Connection: close`（或 HTTP/1.0 非 keep-alive）后主动关闭并重建连接，单独计入 `keepalive_reconnects`（不记入错误）。保留 `--ignore-conn-close` 开关，仅供单变量对照实验复现旧客户端行为。
   - 拆分 `error` 分类：传输/解析异常按 `err_timeout`、`err_eof`、`err_reset`、`err_io`、`err_parse`、`err_other` 分桶，非 200/429/503 HTTP 状态码按 `http_<status>` 分桶；`uncertain` 文件扩展为 `uid\tcat\tdetail`（首列仍为 `uid`，兼容原有对账入库）。
   - **严格不自动重试**：任何发包后异常均直接记入 `uncertain` 并关闭旧连接，不重发可能已被服务端受理的下单请求。
   - 将延迟直方图键名从 `ttfb` 改为 `resp`，并显式标注 `latency_metric: "full_response_ms"`（写完请求到读完完整响应体）。
2. **`p0v_harness.py`**：
   - `run_load()` / `measure()` 汇总 `error_breakdown`、`error_total`、`error_rate`、`keepalive_reconnects`、`resp_p50_ms` / `resp_p99_ms` 与显式 `denominators` 说明。
   - `drain()` 修复首轮 `last = -1` 误把零积压核验墙时计入 `drain_sec` 的问题，拆分 `drain_sec`（真实排空时长，停压后无新增落库时为 `0.0`）与 `drain_verify_sec`（3 次稳态确认轮询墙时）；无排空积压时 `drain_only_tps` 输出 `null`，并保留 `persisted_tps_including_verify` 以便与 21:50 旧记录同口径比对。
   - `ladder()` 默认 `allow_secondary=False`（不再自动接续 `hot-bucket` / `fallback`），`all` 默认不自动接续 `faults`；新增 `single <baseline|p0> <concurrency> [reps] [seconds] [--ignore-conn-close]` 子命令，仅供最小隔离普通下单对照。
   - `app_cmd()` 保持全部默认参数不变；仅在显式设置 `P0V_DIAG_TOMCAT_MAX_KEEP_ALIVE` 时追加 `--server.tomcat.max-keep-alive-requests=<val>` 用于临时隔离诊断，并在日志和结果 JSON 中标注 `DIAG-ONLY`（测完必须立刻取消该环境变量，不得当作修复方案）。
3. **现场应用边界**：
   - 本分支仍故意不包含 `compose.yml`。在 EE317 隔离栈应用时，仅同步上述安全 diff（`load_ids.py`、`p0v_harness.py` 的观测/客户端/护栏逻辑），保留现场原有的隔离 `compose.yml`、凭据与路径绑定。

## P0 剩余验收分支变更说明（`review/p0v-remaining-acceptance-20261211`，相对 `5c453ec2a5100709be545085bc152ac75a436b4a`）

1. **`load_ids.py`**：保持与 `5c453ec2a5100709be545085bc152ac75a436b4a` **字节完全相同**，沿用已通过 A/B 实测验证的 HTTP 客户端。
2. **`p0v_harness.py`**：
   - 彻底禁止自动续跑下一场景：移除 `all`/`secondary`/`faults` 串联路径，改为独立单场景显式子命令（`hot-bucket`、`fallback`、`fault-mixed`、`fault-kill`、`fault-refund`）。
   - `fault_mixed()` 改为先停应用入队 200 条交错消息并校验 `ready == 200 && consumers == 0` 再启 P0，补齐精确主键区间、50 条 `REDIS_REFUND`、`SCARD seckill:refund:1 == 50` 与 `order.dlq.queue == 0` 核验。
   - `fault_kill()` 改用 `load_ids.py --duration`（默认 `c=32, 15s`）提高真实在途窗口命中率，补齐重启后 `consumers == 4`、`dlq == 0` 与 `0 <= redis_db_gap == db_stock - redis_stock <= uncertain_responses` 的严格核算。
   - `fault_refund_and_redis()` 改为先停应用灌入 10,000 条过期单再启应用（消除灌数与扫表竞态），补齐 `db_refund_tps` / `redis_relay_tps`、`order_set == 0`、`refund_set == count` 校验，并将 Part B Redis 断连默认窗口设为 `5s`。
   - 补齐近瓶颈观测：`docker stats` 增加 `MemPerc`/`NetIO`/`BlockIO`/`PIDs`，MySQL 增加 `Innodb_row_lock_time_max`/`Innodb_log_writes`/`Innodb_os_log_fsyncs`/`Buffer Pool` 读写/连接线程与 cgroup 读 I/O，新增 `redis_metrics`、`mq_stats_delta`、`mq_dlq_messages`、`bucket_stocks_after`、`jvm_metrics`（`/proc/1/status` + 只读探测 `/actuator/prometheus`）及显式 `unavailable_metrics` 清单。
3. **`P0_REMAINING_ACCEPTANCE_PLAN.md`**：新增供独立 Chat 只读复核的完整方案、固定参数、执行顺序、旧/新对照边界、故障判据、指标分母、不可采集项与待裁决事项。
