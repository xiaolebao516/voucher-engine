-- KEYS[1]: 库存 key, 例如 seckill:stock:1
-- KEYS[2]: 已购用户集合 key, 例如 seckill:order:1
-- KEYS[3]: (可选) 待确认/待恢复 Hash key, 例如 seckill:pending:1
-- KEYS[4]: (可选) 最终对账乐观栅栏 key, 例如 seckill:reconcile:fence:1
-- KEYS[5]: (可选) 按 orderId 粒度的幂等回滚保护 key, 例如 seckill:rollback:{orderId}
-- ARGV[1]: 用户 ID
-- ARGV[2]: (可选) pending field，格式 "orderId:userId"
-- ARGV[3]: (可选) 幂等保护 key TTL 秒数，默认 604800 (7天)

local mutated = false

-- 无论用户是否仍在集合内，若传入 pendingKey+field 先原子 O(1) 移除 pending 凭据
if (KEYS[3] ~= nil and ARGV[2] ~= nil) then
    if redis.call('hdel', KEYS[3], ARGV[2]) > 0 then
        mutated = true
    end
end

-- 若传入按 orderId 粒度的幂等保护 key 且已执行过回滚，则直接幂等跳过，
-- 避免 HSCAN 重复字段、并发扫描或锁过期重放误退同一用户后续新订单 O2 的库存与去重记录。
-- 注意：不以 HDEL==1 作为门槛，因为迟到 ACK 的 PendingOrderTracker 可能已先删除 pending。
if (KEYS[5] ~= nil and KEYS[5] ~= '' and redis.call('EXISTS', KEYS[5]) == 1) then
    if (mutated and KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
        redis.call('del', KEYS[4])
    end
    return 3
end

local guardTtl = tonumber(ARGV[3]) or 604800

local function markRollbackGuard()
    if (KEYS[5] ~= nil and KEYS[5] ~= '') then
        redis.call('SET', KEYS[5], '1', 'EX', guardTtl)
    end
end

-- 如果用户不在集合里，直接退出，确认在集合里才继续，防止多扣/多补库存
if (redis.call('sismember', KEYS[2], ARGV[1]) == 0) then
    markRollbackGuard()
    if (mutated and KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
        redis.call('del', KEYS[4])
    end
    return 0
end

-- 移除用户抢券记录，补偿库存
-- 已下架或库存 Key 缺失时，不通过 INCR 重新创建库存。
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('srem', KEYS[2], ARGV[1])
    markRollbackGuard()
    if (KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
        redis.call('del', KEYS[4])
    end
    return 2
end
redis.call('srem', KEYS[2], ARGV[1])
redis.call('incr', KEYS[1])
markRollbackGuard()
if (KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
    redis.call('del', KEYS[4])
end
return 1
