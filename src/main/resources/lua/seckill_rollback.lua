-- KEYS[1]: 库存 key, 例如 seckill:stock:1
-- KEYS[2]: 已购用户集合 key, 例如 seckill:order:1
-- KEYS[3]: (可选) 待确认/待恢复 Hash key, 例如 seckill:pending:1
-- KEYS[4]: (可选) 最终对账乐观栅栏 key, 例如 seckill:reconcile:fence:1
-- ARGV[1]: 用户 ID
-- ARGV[2]: (可选) pending field，格式 "orderId:userId"

local mutated = false

-- 无论用户是否仍在集合内，若传入 pendingKey+field 先原子 O(1) 移除 pending 凭据
if (KEYS[3] ~= nil and ARGV[2] ~= nil) then
    if redis.call('hdel', KEYS[3], ARGV[2]) > 0 then
        mutated = true
    end
end

-- 如果用户不在集合里，直接退出，确认在集合里才继续，防止多扣/多补库存
if (redis.call('sismember', KEYS[2], ARGV[1]) == 0) then
    if (mutated and KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
        redis.call('del', KEYS[4])
    end
    return 0
end

-- 移除用户抢券记录，补偿库存
-- 已下架或库存 Key 缺失时，不通过 INCR 重新创建库存。
if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call('srem', KEYS[2], ARGV[1])
    if (KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
        redis.call('del', KEYS[4])
    end
    return 2
end
redis.call('srem', KEYS[2], ARGV[1])
redis.call('incr', KEYS[1])
if (KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
    redis.call('del', KEYS[4])
end
return 1
