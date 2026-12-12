-- F1 方案 A 增量迁移：为 tb_voucher_order 新增可空归属列 claim_token（不建二级索引）。
-- 仅用于已有 MySQL 8.0 数据库的增量迁移；新库 init.sql 已包含该列。
-- 兼容与发布顺序要求：
--   1. 先在目标库执行本 DDL（MySQL 8.0 末尾新增可空列支持 ALGORITHM=INSTANT，不重建表、存量行默认 NULL）；
--   2. 旧版应用显式列写入继续默认落 NULL，向前兼容；新版消费端依赖该列已存在，须先 DDL 后发应用；
--   3. 离线/测试环境须在停止应用或独立测试库完成核验，禁止直接在未授权线上库执行。
ALTER TABLE `tb_voucher_order`
  ADD COLUMN `claim_token` BIGINT NULL DEFAULT NULL COMMENT '冲突/换桶路径事务内唯一归属凭据；正常批处理快路径保持NULL',
  ALGORITHM=INSTANT;
