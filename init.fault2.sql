-- Isolated schema for run ve-p0v-fault2-20261212, database voucher_p0vfault2.
-- Baseline shape (no P0 covering index). The harness adds that index only for P0.
-- Sentinel must match before any destructive statement.

CREATE TABLE `tb_voucher` (
  `id` BIGINT NOT NULL AUTO_INCREMENT,
  `title` VARCHAR(128) NOT NULL,
  `stock` INT NOT NULL,
  `stock_bucket_count` INT NOT NULL DEFAULT 0,
  `status` TINYINT NOT NULL DEFAULT 1,
  `begin_time` DATETIME NOT NULL,
  `end_time` DATETIME NOT NULL,
  `expire_seconds` INT NOT NULL DEFAULT 900,
  `version` INT NOT NULL DEFAULT 0,
  `create_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE `tb_voucher_stock_bucket` (
  `voucher_id` BIGINT NOT NULL,
  `bucket_id` INT NOT NULL,
  `stock` INT NOT NULL,
  PRIMARY KEY (`voucher_id`, `bucket_id`),
  CHECK (`stock` >= 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE `tb_voucher_order` (
  `id` BIGINT NOT NULL,
  `user_id` BIGINT NOT NULL,
  `voucher_id` BIGINT NOT NULL,
  `stock_bucket_id` INT NULL,
  `status` TINYINT NOT NULL DEFAULT 0,
  `create_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `use_time` DATETIME NULL,
  `refund_time` DATETIME NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_user_voucher` (`user_id`, `voucher_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE `tb_mq_consume_log` (
  `msg_id` VARCHAR(64) NOT NULL,
  `biz_type` VARCHAR(32) NOT NULL,
  `create_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`msg_id`),
  KEY `idx_create_time` (`create_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO `tb_voucher` (`id`, `title`, `stock`, `status`, `begin_time`, `end_time`, `expire_seconds`)
VALUES (1, 'p0v-isolated-fake', 100, 1, '2020-01-01 00:00:00', '2099-12-31 23:59:59', 86400);

CREATE TABLE `tb_local_message` (
  `id` BIGINT NOT NULL,
  `biz_type` VARCHAR(32) NOT NULL,
  `biz_id` VARCHAR(64) NOT NULL,
  `exchange` VARCHAR(128) NOT NULL,
  `routing_key` VARCHAR(128) NOT NULL,
  `payload` TEXT NOT NULL,
  `trace_id` VARCHAR(64) DEFAULT NULL,
  `status` TINYINT NOT NULL DEFAULT 0,
  `retry_count` INT NOT NULL DEFAULT 0,
  `next_retry_time` DATETIME NOT NULL,
  `create_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `update_time` DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
  PRIMARY KEY (`id`),
  UNIQUE KEY `uk_biz` (`biz_type`, `biz_id`),
  KEY `idx_status_next_retry` (`status`, `next_retry_time`),
  KEY `idx_status_update_time` (`status`, `update_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE `p0v_sentinel` (
  `id` INT NOT NULL,
  `run_id` VARCHAR(64) NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

INSERT INTO `p0v_sentinel` (`id`, `run_id`) VALUES (1, 've-p0v-fault2-20261212');

CREATE TABLE `p0v_http_ok` (
  `id` BIGINT NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE `p0v_uncertain_user` (
  `user_id` BIGINT NOT NULL,
  PRIMARY KEY (`user_id`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
