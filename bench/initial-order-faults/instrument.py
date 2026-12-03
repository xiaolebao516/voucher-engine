"""Apply test-only hooks to an exported source tree."""
import argparse
from pathlib import Path
import shutil

HERE = Path(__file__).resolve().parent
PACKAGE = Path("src/main/java/com/engine/voucher")
HOOK = "com.engine.voucher.Faults"


def change(source, replacements):
    text = source.read_text(encoding="utf-8")
    for before, after in replacements:
        if text.count(before) != 1:
            raise ValueError(f"{source}: expected exactly one anchor: {before!r}")
        text = text.replace(before, after)
    source.write_text(text, encoding="utf-8")


def baseline(package):
    change(package / "service/VoucherOrderServiceImpl.java", [
        ("if (Long.valueOf(0L).equals(result)) {",
         f"if (Long.valueOf(0L).equals(result)) {{\n            {HOOK}.afterReserve(userId);"),
        ("rabbitTemplate.convertAndSend(",
         f'var correlation = new CorrelationData("SECKILL:" + orderId + ":" + voucherId + ":" + userId);\n'
         f"                {HOOK}.beforePublish(userId, orderId);\n"
         "                rabbitTemplate.convertAndSend("),
        ('new CorrelationData("SECKILL:" + orderId + ":" + voucherId + ":" + userId)\n                );',
         f"correlation\n                );\n                {HOOK}.afterPublish(userId, orderId, correlation);"),
        ("stringRedisTemplate.execute(SECKILL_SCRIPT_ROLLBACK,",
         f"{HOOK}.beforeRollback(userId, orderId);\n                    stringRedisTemplate.execute(SECKILL_SCRIPT_ROLLBACK,"),
    ])
    change(package / "config/RabbitConfirmConfig.java", [
        ('boolean delivered = ack && correlationData.getReturned() == null;',
         'if (id.startsWith("SECKILL:")) {\n'
         '                String[] faultParts = id.split(":");\n'
         f"                if ({HOOK}.suppressConfirm(Long.parseLong(faultParts[3]), "
         "Long.parseLong(faultParts[1]))) return;\n"
         '            }\n'
         '            boolean delivered = ack && correlationData.getReturned() == null;'),
    ])


def candidate(package):
    change(package / "service/VoucherOrderServiceImpl.java", [
        ("initialOrderPublisher.dispatch(payload);",
         f"{HOOK}.afterReserve(userId);\n            initialOrderPublisher.dispatch(payload);"),
    ])
    change(package / "service/InitialOrderPublisher.java", [
        ('String traceId = JSONUtil.parseObj(payload).getStr("traceId");',
         "var faultPayload = JSONUtil.parseObj(payload);\n"
         '            long faultUser = faultPayload.getLong("userId");\n'
         '            long faultOrder = faultPayload.getLong("orderId");\n'
         '            String traceId = faultPayload.getStr("traceId");\n'
         f"            {HOOK}.beforePublish(faultUser, faultOrder);"),
        ("}, correlation);\n            correlation.getFuture().whenComplete((confirm, error) -> {",
         f"}}, correlation);\n            {HOOK}.afterPublish(faultUser, faultOrder, correlation);\n"
         "            correlation.getFuture().whenComplete((confirm, error) -> {\n"
         f"                if ({HOOK}.suppressConfirm(faultUser, faultOrder)) return;"),
    ])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("variant", choices=("baseline", "candidate"))
    parser.add_argument("scratch", type=Path)
    args = parser.parse_args()
    package = args.scratch / PACKAGE
    if (args.scratch / ".git").exists() or (package / "Faults.java").exists():
        parser.error("Provide a fresh Git archive, outside a worktree")
    change(package / "mq/OrderCreateConsumer.java", [
        ("TxOutcome outcome = stockBucketService.execute(",
         f"{HOOK}.beforeConsume(voucherId, userId, orderId);\n"
         "                TxOutcome outcome = stockBucketService.execute("),
    ])
    (baseline if args.variant == "baseline" else candidate)(package)
    shutil.copyfile(HERE / "Faults.java", package / "Faults.java")


if __name__ == "__main__":
    main()
