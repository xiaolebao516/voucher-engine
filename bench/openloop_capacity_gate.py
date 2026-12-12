#!/usr/bin/env python3
"""Offline open-loop (fixed-arrival-rate) capacity experiment spec & evidence gate.

Strictly offline: no Docker API, no subprocess launch, no network I/O, no host
mutation, no fault injection, no vulnerability reproduction, no arbitrary target.
Evaluates fixed-arrival-rate capacity steps on the frozen P0 baseline
(a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf) in an isolated EE317 synthetic stack.
"""

from __future__ import annotations

import json
import math
import sys
from typing import Any

PINNED_BUSINESS_SHA = "a3f5c490ca07b08a5ff4578ffa4336f32a8bcbbf"
PINNED_JAR_SHA256 = "347c2082a35796c3d3ad7fecc10eea768c523b31fccd0b3052d37edf185d0fb9"
PINNED_TARGET_HOST = "cap-openloop-app"
PINNED_TARGET_PORT = 8081

PINNED_IMAGES = {
    "mysql": "7dcddc01f13bab2f15cde676d44d01f61fc9f99fe7785e86196dfc07d358ae2b",
    "redis": "7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe",
    "rabbitmq": "606d8c0d6b3c18d1da9afc53bc7cdb2a8d5486df91b5a9830e9e07626c9ae281",
    "app": "d5ba8a33c5ed157816c148ec3010926438430d197cd435324c9ef17fd86df75f",
}

REQUIRED_QUEUES = (
    "order.create.queue",
    "order.delay.queue",
    "order.retry.5s.queue",
    "order.retry.30s.queue",
    "order.dlq.queue",
    "order.timeout.dlq",
)

INITIAL_STOCK = 1_000_000
BUCKET_COUNT = 16
STOCK_PER_BUCKET = INITIAL_STOCK // BUCKET_COUNT

DEFAULT_LADDER_QPS = (2000, 4000, 5000, 6000, 7000, 8000, 10000, 12000)
MAX_LADDER_QPS = 12000
STEP_DURATION_SEC = 30

# Client saturation thresholds (any breach => INVALID_CLIENT_SATURATED)
MIN_SEND_RATE_RATIO = 0.98
MAX_CLIENT_DELAY_P99_MS = 20.0
MAX_LANE_UTILIZATION = 0.85
MAX_CLIENT_CPU_PCT = 75.0
MAX_CLIENT_EVENT_LOOP_P99_MS = 15.0

# Null-server calibration thresholds (stricter than live app steps)
NULL_MIN_SEND_RATE_RATIO = 0.99
NULL_MAX_CLIENT_DELAY_P99_MS = 10.0

# Safe Capacity (SLA) thresholds
SAFE_MIN_ACCEPT_RATIO = 0.99
SAFE_MAX_ERROR_RATE = 0.001
SAFE_MIN_PERSIST_TO_ACCEPT_RATIO = 0.98
SAFE_MAX_DRAIN_SEC = 2.0
SAFE_MAX_E2E_P95_MS = 25.0
SAFE_MAX_E2E_P99_MS = 50.0

# Server saturation / cliff stop thresholds
CLIFF_MIN_ACCEPT_RATIO = 0.95
CLIFF_MAX_ERROR_RATE = 0.01
CLIFF_MAX_E2E_P99_MS = 200.0
CLIFF_MAX_DRAIN_SEC = 30.0
CLIFF_MAX_MQ_READY_SLOPE = 500.0


def _is_nonneg_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool) and val >= 0


def _is_finite_nonneg(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val >= 0


def _is_finite_pos(val: Any) -> bool:
    return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val) and val > 0


def validate_target_guard(host: str, port: int) -> None:
    """Fail-closed guard preventing arbitrary target URLs or hosts."""
    if host != PINNED_TARGET_HOST or port != PINNED_TARGET_PORT:
        raise ValueError(
            f"refusing unapproved target {host!r}:{port!r}; "
            f"only {PINNED_TARGET_HOST}:{PINNED_TARGET_PORT} is allowed"
        )


def build_isolated_compose_spec(project: str, loadgen_image: str = "node:20-alpine") -> dict[str, Any]:
    """Generate a sanitized, isolated Compose specification (no secrets, no host ports)."""
    if not isinstance(project, str) or not project.startswith("ve-cap-openloop-"):
        raise ValueError("project name must start with 've-cap-openloop-'")

    net = ["isolated"]

    def svc(image: str, **extra: Any) -> dict[str, Any]:
        return {
            "image": image,
            "pull_policy": "never",
            "restart": "no",
            "networks": net,
            **extra,
        }

    return {
        "name": project,
        "services": {
            "mysql": svc(
                "mysql:8.0",
                environment={
                    "MYSQL_DATABASE": "voucher_cap_openloop",
                    "MYSQL_ROOT_PASSWORD": "${CAP_MYSQL_ROOT_PASSWORD:?synthetic only}",
                    "TZ": "Asia/Shanghai",
                },
                command=[
                    "--transaction-isolation=REPEATABLE-READ",
                    "--innodb-flush-log-at-trx-commit=1",
                    "--sync-binlog=1",
                    "--innodb-buffer-pool-size=268435456",
                ],
                volumes=["dbdata:/var/lib/mysql", "./schema.sql:/docker-entrypoint-initdb.d/01-cap.sql:ro"],
            ),
            "redis": svc(
                "redis:7-alpine",
                environment={"TZ": "Asia/Shanghai"},
                command=[
                    "redis-server",
                    "--appendonly",
                    "yes",
                    "--maxmemory",
                    "256mb",
                    "--maxmemory-policy",
                    "noeviction",
                ],
                volumes=["redisdata:/data"],
            ),
            "rabbitmq": svc(
                "rabbitmq:3.13-management-alpine",
                environment={
                    "RABBITMQ_DEFAULT_USER": "capopen",
                    "RABBITMQ_DEFAULT_PASS": "${CAP_MQ_PASSWORD:?synthetic only}",
                    "RABBITMQ_DEFAULT_VHOST": "capopen",
                    "TZ": "Asia/Shanghai",
                },
                volumes=["mqdata:/var/lib/rabbitmq"],
            ),
            "app": svc(
                "eclipse-temurin:17-jre",
                networks={"isolated": {"aliases": [PINNED_TARGET_HOST]}},
                entrypoint=["java", "-jar", "/app/app.jar"],
                volumes=["./app.jar:/app/app.jar:ro"],
                environment={
                    "TZ": "Asia/Shanghai",
                    "SPRING_DATASOURCE_URL": (
                        "jdbc:mysql://mysql:3306/voucher_cap_openloop"
                        "?useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true"
                    ),
                    "SPRING_DATASOURCE_USERNAME": "root",
                    "SPRING_DATASOURCE_PASSWORD": "${CAP_MYSQL_ROOT_PASSWORD:?synthetic only}",
                    "SPRING_DATASOURCE_HIKARI_MAXIMUM_POOL_SIZE": "10",
                    "SPRING_DATASOURCE_HIKARI_TRANSACTION_ISOLATION": "TRANSACTION_REPEATABLE_READ",
                    "SPRING_DATA_REDIS_HOST": "redis",
                    "SPRING_DATA_REDIS_PORT": "6379",
                    "SPRING_RABBITMQ_HOST": "rabbitmq",
                    "SPRING_RABBITMQ_PORT": "5672",
                    "SPRING_RABBITMQ_USERNAME": "capopen",
                    "SPRING_RABBITMQ_PASSWORD": "${CAP_MQ_PASSWORD:?synthetic only}",
                    "SPRING_RABBITMQ_VIRTUAL_HOST": "capopen",
                    "SECKILL_RATE_LIMIT_ENABLED": "false",
                    "SECKILL_ORDER_CONSUMER_CONCURRENCY": "4",
                    "SECKILL_ORDER_CONSUMER_BATCH_SIZE": "250",
                    "SECKILL_ORDER_CONSUMER_PREFETCH": "500",
                    "SECKILL_ORDER_CONSUMER_RECEIVE_TIMEOUT_MS": "10",
                    "SERVER_PORT": str(PINNED_TARGET_PORT),
                },
            ),
            "loadgen": svc(
                loadgen_image,
                profiles=["load"],
                environment={
                    "TZ": "Asia/Shanghai",
                    "TARGET_HOST": PINNED_TARGET_HOST,
                    "TARGET_PORT": str(PINNED_TARGET_PORT),
                },
                volumes=["./out:/out"],
            ),
        },
        "networks": {"isolated": {"internal": True}},
        "volumes": {"dbdata": {}, "redisdata": {}, "mqdata": {}},
    }


def evaluate_null_control(report: dict[str, Any]) -> dict[str, Any]:
    """Verify null-server calibration proves the load generator can hold target rate."""
    reasons: list[str] = []
    target_qps = report.get("target_qps")
    duration_sec = report.get("duration_sec")
    sent_total = report.get("sent_total")
    client_delay_p99_ms = report.get("client_delay_p99_ms")
    max_in_flight = report.get("max_in_flight")
    total_lanes = report.get("total_lanes")
    client_cpu_pct = report.get("client_cpu_pct")

    if not (_is_finite_pos(target_qps) and _is_finite_pos(duration_sec) and _is_nonneg_int(sent_total)):
        raise ValueError("null_control missing valid target_qps, duration_sec, or sent_total")
    if not (_is_finite_nonneg(client_delay_p99_ms) and _is_nonneg_int(max_in_flight) and _is_nonneg_int(total_lanes) and total_lanes > 0):
        raise ValueError("null_control missing valid client_delay_p99_ms, max_in_flight, or total_lanes")

    sent_qps = sent_total / duration_sec
    send_rate_ratio = sent_qps / target_qps
    lane_util = max_in_flight / total_lanes

    if send_rate_ratio < NULL_MIN_SEND_RATE_RATIO:
        reasons.append(f"send_rate_ratio={send_rate_ratio:.4f} < {NULL_MIN_SEND_RATE_RATIO}")
    if client_delay_p99_ms > NULL_MAX_CLIENT_DELAY_P99_MS:
        reasons.append(f"client_delay_p99_ms={client_delay_p99_ms:.2f} > {NULL_MAX_CLIENT_DELAY_P99_MS}")
    if lane_util >= MAX_LANE_UTILIZATION:
        reasons.append(f"lane_utilization={lane_util:.3f} >= {MAX_LANE_UTILIZATION}")
    if client_cpu_pct is not None and _is_finite_nonneg(client_cpu_pct) and client_cpu_pct > MAX_CLIENT_CPU_PCT:
        reasons.append(f"client_cpu_pct={client_cpu_pct:.1f} > {MAX_CLIENT_CPU_PCT}")

    return {
        "verdict": "PASS" if not reasons else "FAIL_CALIBRATION",
        "target_qps": target_qps,
        "sent_qps": round(sent_qps, 2),
        "send_rate_ratio": round(send_rate_ratio, 4),
        "client_delay_p99_ms": client_delay_p99_ms,
        "lane_utilization": round(lane_util, 4),
        "reasons": reasons,
    }


def _check_consistency(reconciliation: dict[str, Any], accepted_total: int, uncertain: int) -> list[str]:
    reasons: list[str] = []
    if uncertain != 0:
        reasons.append(f"uncertain_requests={uncertain} != 0")

    persisted_orders = reconciliation.get("persisted_orders")
    confirmed_ids_match = reconciliation.get("confirmed_ids_exact_match")
    dup_orders = reconciliation.get("duplicate_orders")
    neg_buckets = reconciliation.get("negative_buckets")
    bucket_sum = reconciliation.get("db_bucket_stock_sum")
    redis_stock = reconciliation.get("redis_stock")
    redis_users_match = reconciliation.get("redis_users_exact_match")
    outbox_pending = reconciliation.get("outbox_pending")
    consume_log = reconciliation.get("consume_log_count")
    refund_members = reconciliation.get("refund_members")
    queues_settled = reconciliation.get("all_six_queues_settled")

    if not _is_nonneg_int(persisted_orders) or persisted_orders != accepted_total:
        reasons.append(f"persisted_orders={persisted_orders} != accepted_total={accepted_total}")
    if confirmed_ids_match is not True:
        reasons.append("confirmed_ids_exact_match is not True")
    if dup_orders != 0:
        reasons.append(f"duplicate_orders={dup_orders} != 0")
    if neg_buckets != 0:
        reasons.append(f"negative_buckets={neg_buckets} != 0")
    expected_stock = INITIAL_STOCK - accepted_total
    if bucket_sum != expected_stock:
        reasons.append(f"db_bucket_stock_sum={bucket_sum} != expected={expected_stock}")
    if redis_stock != expected_stock:
        reasons.append(f"redis_stock={redis_stock} != expected={expected_stock}")
    if redis_users_match is not True:
        reasons.append("redis_users_exact_match is not True")
    if outbox_pending != 0 or consume_log != 0 or refund_members != 0:
        reasons.append(
            f"residue detected: outbox={outbox_pending}, consume_log={consume_log}, refund={refund_members}"
        )
    if queues_settled is not True:
        reasons.append("all_six_queues_settled is not True")
    return reasons


def attribute_bottleneck(telemetry: dict[str, Any], verdict: str) -> str:
    """Classify primary bottleneck from four-layer telemetry without guessing."""
    if verdict == "INVALID_CLIENT_SATURATED":
        return "CLIENT_BOUND"
    if verdict == "SAFE":
        return "UNSATURATED"

    app_cpu = telemetry.get("app_cpu_pct")
    tomcat_busy_ratio = telemetry.get("tomcat_busy_ratio")
    hikari_pending = telemetry.get("hikari_pending_max")
    db_cpu = telemetry.get("db_cpu_pct")
    db_lock_waits = telemetry.get("db_row_lock_waits_delta")
    mq_ready_max = telemetry.get("mq_ready_max")
    redis_cpu = telemetry.get("redis_cpu_pct")

    if _is_finite_nonneg(db_cpu) and db_cpu >= 80.0:
        return "DB_CPU_OR_IO_BOUND"
    if _is_finite_nonneg(hikari_pending) and hikari_pending > 0 and _is_finite_nonneg(db_lock_waits) and db_lock_waits > 0:
        return "DB_COMMIT_OR_LOCK_BOUND"
    if _is_finite_nonneg(mq_ready_max) and mq_ready_max >= 5000:
        return "MQ_CONSUMER_OR_DB_DRAIN_BOUND"
    if _is_finite_nonneg(redis_cpu) and redis_cpu >= 80.0:
        return "REDIS_BOUND"
    if (_is_finite_nonneg(app_cpu) and app_cpu >= 80.0) or (
        _is_finite_nonneg(tomcat_busy_ratio) and tomcat_busy_ratio >= 0.85
    ):
        return "APP_CPU_OR_TOMCAT_BOUND"
    return "UNATTRIBUTED_INSUFFICIENT_TELEMETRY"


def evaluate_step(
    step_spec: dict[str, Any],
    client: dict[str, Any],
    reconciliation: dict[str, Any],
    timing: dict[str, Any],
    telemetry: dict[str, Any],
) -> dict[str, Any]:
    """Evaluate one fixed-arrival-rate capacity step with fail-closed gates."""
    validate_target_guard(step_spec["target_host"], step_spec["target_port"])
    if step_spec.get("business_sha") != PINNED_BUSINESS_SHA:
        raise ValueError("business_sha mismatch")
    if step_spec.get("jar_sha256") != PINNED_JAR_SHA256:
        raise ValueError("jar_sha256 mismatch")
    if step_spec.get("rate_limit_enabled") is not False:
        raise ValueError("SECKILL_RATE_LIMIT_ENABLED must be False for capacity ladder")

    target_qps = step_spec["target_qps"]
    duration_sec = step_spec["duration_sec"]
    if not (_is_finite_pos(target_qps) and target_qps <= MAX_LADDER_QPS and _is_finite_pos(duration_sec)):
        raise ValueError("invalid target_qps or duration_sec")

    planned_requests = int(round(target_qps * duration_sec))
    elapsed_sec = client["elapsed_sec"]
    sent_total = client["sent_total"]
    cats = client["cats"]
    accepted_total = cats.get("200", 0)
    uncertain = cats.get("uncertain", 0)
    non_200 = sent_total - accepted_total
    if sum(cats.values()) != sent_total:
        raise ValueError("classified response categories do not sum to sent_total")

    inject_sec = timing["inject_sec"]
    drain_sec = timing["drain_sec"]
    verify_wait_sec = timing["verify_wait_sec"]
    if not (_is_finite_pos(elapsed_sec) and _is_finite_pos(inject_sec) and _is_finite_nonneg(drain_sec) and _is_finite_nonneg(verify_wait_sec)):
        raise ValueError("invalid timing fields")

    sent_qps = sent_total / elapsed_sec
    accepted_qps = accepted_total / elapsed_sec
    persisted_orders = reconciliation.get("persisted_orders", 0)
    persisted_tps = persisted_orders / (inject_sec + drain_sec)

    send_rate_ratio = sent_qps / target_qps
    accept_to_target_ratio = accepted_qps / target_qps
    persist_to_accept_ratio = (persisted_tps / accepted_qps) if accepted_qps > 0 else 0.0
    error_rate = (non_200 / sent_total) if sent_total > 0 else 1.0

    # 1. Check consistency first (hard fail)
    consistency_reasons = _check_consistency(reconciliation, accepted_total, uncertain)

    # 2. Check load-generator saturation (not just nominal concurrency!)
    client_reasons: list[str] = []
    client_delay_p99_ms = client["client_delay_p99_ms"]
    max_in_flight = client["max_in_flight"]
    total_lanes = client["total_lanes"]
    lane_util = max_in_flight / total_lanes if total_lanes > 0 else 1.0
    client_cpu_pct = telemetry.get("client_cpu_pct")
    event_loop_p99_ms = telemetry.get("client_event_loop_p99_ms")

    if send_rate_ratio < MIN_SEND_RATE_RATIO:
        client_reasons.append(f"send_rate_ratio={send_rate_ratio:.4f} < {MIN_SEND_RATE_RATIO}")
    if client_delay_p99_ms > MAX_CLIENT_DELAY_P99_MS:
        client_reasons.append(f"client_delay_p99_ms={client_delay_p99_ms:.2f} > {MAX_CLIENT_DELAY_P99_MS}")
    if lane_util >= MAX_LANE_UTILIZATION:
        client_reasons.append(f"lane_utilization={lane_util:.3f} >= {MAX_LANE_UTILIZATION}")
    if _is_finite_nonneg(client_cpu_pct) and client_cpu_pct > MAX_CLIENT_CPU_PCT:
        client_reasons.append(f"client_cpu_pct={client_cpu_pct:.1f} > {MAX_CLIENT_CPU_PCT}")
    if _is_finite_nonneg(event_loop_p99_ms) and event_loop_p99_ms > MAX_CLIENT_EVENT_LOOP_P99_MS:
        client_reasons.append(f"client_event_loop_p99_ms={event_loop_p99_ms:.2f} > {MAX_CLIENT_EVENT_LOOP_P99_MS}")

    # 3. Check server saturation / cliff & Safe Capacity criteria
    e2e_p95_ms = client["e2e_p95_ms"]
    e2e_p99_ms = client["e2e_p99_ms"]
    mq_ready_slope = telemetry.get("mq_ready_slope_per_sec", 0.0)

    cliff_reasons: list[str] = []
    if accept_to_target_ratio < CLIFF_MIN_ACCEPT_RATIO:
        cliff_reasons.append(f"accepted_qps/target_qps={accept_to_target_ratio:.4f} < {CLIFF_MIN_ACCEPT_RATIO}")
    if error_rate > CLIFF_MAX_ERROR_RATE:
        cliff_reasons.append(f"error_rate={error_rate:.4f} > {CLIFF_MAX_ERROR_RATE}")
    if e2e_p99_ms > CLIFF_MAX_E2E_P99_MS:
        cliff_reasons.append(f"e2e_p99_ms={e2e_p99_ms:.2f} > {CLIFF_MAX_E2E_P99_MS}")
    if drain_sec > CLIFF_MAX_DRAIN_SEC:
        cliff_reasons.append(f"drain_sec={drain_sec:.2f} > {CLIFF_MAX_DRAIN_SEC}")
    if _is_finite_nonneg(mq_ready_slope) and mq_ready_slope > CLIFF_MAX_MQ_READY_SLOPE:
        cliff_reasons.append(f"mq_ready_slope={mq_ready_slope:.1f} > {CLIFF_MAX_MQ_READY_SLOPE}")

    sla_breaches: list[str] = []
    if accept_to_target_ratio < SAFE_MIN_ACCEPT_RATIO:
        sla_breaches.append(f"accepted_qps/target_qps={accept_to_target_ratio:.4f} < {SAFE_MIN_ACCEPT_RATIO}")
    if error_rate > SAFE_MAX_ERROR_RATE:
        sla_breaches.append(f"error_rate={error_rate:.4f} > {SAFE_MAX_ERROR_RATE}")
    if persist_to_accept_ratio < SAFE_MIN_PERSIST_TO_ACCEPT_RATIO:
        sla_breaches.append(
            f"persisted_tps/accepted_qps={persist_to_accept_ratio:.4f} < {SAFE_MIN_PERSIST_TO_ACCEPT_RATIO}"
        )
    if drain_sec > SAFE_MAX_DRAIN_SEC:
        sla_breaches.append(f"drain_sec={drain_sec:.2f} > {SAFE_MAX_DRAIN_SEC}")
    if e2e_p95_ms > SAFE_MAX_E2E_P95_MS:
        sla_breaches.append(f"e2e_p95_ms={e2e_p95_ms:.2f} > {SAFE_MAX_E2E_P95_MS}")
    if e2e_p99_ms > SAFE_MAX_E2E_P99_MS:
        sla_breaches.append(f"e2e_p99_ms={e2e_p99_ms:.2f} > {SAFE_MAX_E2E_P99_MS}")

    if consistency_reasons:
        verdict = "FAIL_CONSISTENCY"
        should_stop = True
        reasons = consistency_reasons
    elif client_reasons:
        verdict = "INVALID_CLIENT_SATURATED"
        should_stop = True
        reasons = client_reasons
    elif cliff_reasons:
        verdict = "SATURATED"
        should_stop = True
        reasons = cliff_reasons
    elif sla_breaches:
        verdict = "VALID_ABOVE_SLA"
        should_stop = target_qps >= MAX_LADDER_QPS
        reasons = sla_breaches
    else:
        verdict = "SAFE"
        should_stop = target_qps >= MAX_LADDER_QPS
        reasons = []

    return {
        "verdict": verdict,
        "should_stop_ladder": should_stop,
        "bottleneck": attribute_bottleneck(telemetry, verdict),
        "reasons": reasons,
        "rates": {
            "planned_qps": target_qps,
            "planned_requests": planned_requests,
            "sent_qps": round(sent_qps, 2),
            "sent_total": sent_total,
            "send_rate_ratio": round(send_rate_ratio, 4),
            "accepted_qps": round(accepted_qps, 2),
            "accepted_total": accepted_total,
            "persisted_tps": round(persisted_tps, 2),
            "persisted_orders": persisted_orders,
        },
        "latency_ms": {
            "client_delay_p99_ms": client_delay_p99_ms,
            "resp_p95_ms": client.get("resp_p95_ms"),
            "resp_p99_ms": client.get("resp_p99_ms"),
            "e2e_p95_ms": e2e_p95_ms,
            "e2e_p99_ms": e2e_p99_ms,
        },
        "errors": {
            "error_rate": round(error_rate, 6),
            "cats": cats,
        },
        "backlog": {
            "drain_sec": drain_sec,
            "verify_wait_sec": verify_wait_sec,
            "mq_ready_max": telemetry.get("mq_ready_max"),
            "mq_unacked_max": telemetry.get("mq_unacked_max"),
            "mq_ready_slope_per_sec": mq_ready_slope,
        },
        "client_health": {
            "max_in_flight": max_in_flight,
            "total_lanes": total_lanes,
            "lane_utilization": round(lane_util, 4),
            "client_cpu_pct": client_cpu_pct,
            "client_event_loop_p99_ms": event_loop_p99_ms,
        },
    }


def summarize_ladder(step_results: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize Safe Capacity vs. Peak Throughput from evaluated ladder steps."""
    safe_steps = [r for r in step_results if r["verdict"] == "SAFE"]
    valid_steps = [r for r in step_results if r["verdict"] in ("SAFE", "VALID_ABOVE_SLA", "SATURATED")]

    safe_capacity_qps = max((r["rates"]["planned_qps"] for r in safe_steps), default=0)
    peak_accepted_qps = max((r["rates"]["accepted_qps"] for r in valid_steps), default=0.0)
    peak_sustained_persisted_tps = max(
        (min(r["rates"]["accepted_qps"], r["rates"]["persisted_tps"]) for r in valid_steps),
        default=0.0,
    )

    stop_step = next((r for r in step_results if r["should_stop_ladder"]), None)
    return {
        "business_sha": PINNED_BUSINESS_SHA,
        "jar_sha256": PINNED_JAR_SHA256,
        "safe_capacity_qps": safe_capacity_qps,
        "peak_accepted_qps": round(peak_accepted_qps, 2),
        "peak_sustained_persisted_tps": round(peak_sustained_persisted_tps, 2),
        "steps_evaluated": len(step_results),
        "stop_verdict": stop_step["verdict"] if stop_step else "INCOMPLETE",
        "stop_bottleneck": stop_step["bottleneck"] if stop_step else "NONE",
    }


def main(argv: list[str]) -> int:
    if len(argv) == 3 and argv[1] == "compose-spec":
        print(json.dumps(build_isolated_compose_spec(argv[2]), indent=2))
        return 0
    print("usage: openloop_capacity_gate.py compose-spec <ve-cap-openloop-...>", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
