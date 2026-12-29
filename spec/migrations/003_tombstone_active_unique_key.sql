-- 003: 让 status=4（已补偿作废墓碑）保留 PRIMARY KEY(id) 拦截迟到僵尸 MQ 消息，
-- 同时通过 STORED 生成列 active_user_id 释放 uk_user_voucher 一人一单约束，
-- 避免永久发布失败退库后，服务恢复同用户再抢时撞旧墓碑导致“返回成功无有效订单”或二次失败误判已成单泄漏库存。
ALTER TABLE `tb_voucher_order`
    MODIFY COLUMN `status` TINYINT NOT NULL DEFAULT 0 COMMENT '状态机：0-待核销 1-锁定中 2-已核销 3-已过期退还 4-已补偿作废墓碑(不占一人一单)',
    ADD COLUMN `active_user_id` BIGINT GENERATED ALWAYS AS (CASE WHEN `status` = 4 THEN NULL ELSE `user_id` END) STORED COMMENT '仅非墓碑订单参与一人一单唯一约束' AFTER `status`,
    DROP INDEX `uk_user_voucher`,
    ADD UNIQUE KEY `uk_user_voucher` (`active_user_id`, `voucher_id`);
