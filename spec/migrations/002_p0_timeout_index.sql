-- P0 增量迁移：为超时批量扫表添加覆盖索引，替代逐单延迟队列与本地消息表写入。
-- 已有数据库停止应用或低峰期执行一次；新库 init.sql 已包含该索引。
ALTER TABLE tb_voucher_order
  ADD KEY idx_status_create_time (status, create_time, id, voucher_id, user_id, stock_bucket_id);
