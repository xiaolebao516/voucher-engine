-- KEYS[1] = seckill:stock:<voucherId>, KEYS[2] = seckill:order:<voucherId>
-- KEYS[3] = seckill:refund:<voucherId> (已补偿订单ID集合，不自动过期)
-- KEYS[4] = (可选) seckill:reconcile:fence:<voucherId> (最终对账乐观栅栏)
-- ARGV[1] = userId, ARGV[2] = orderId，均按字符串传递
-- 0: 已补偿，1: 本次补偿成功，2: 库存缺失，3: 用户记录缺失，4: 库存格式非法
-- 先验证类型、成员及库存，避免可预见的运行时错误留下部分写入。
if redis.call('SISMEMBER', KEYS[3], ARGV[2]) == 1 then
    return 0
end
local stock = redis.call('GET', KEYS[1])
if not stock then
    return 2
end
if stock ~= '0' and not string.match(stock, '^[1-9]%d*$') then
    return 4
end
if tonumber(stock) > 2147483646 then
    return 4
end
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 0 then
    return 3
end

-- 先写幂等标记，避免标记写入失败后已经增加库存。
-- INCR 失败时撤销标记；Lua 的原子执行不代表错误自动回滚。
redis.call('SADD', KEYS[3], ARGV[2])
local incremented = redis.pcall('INCR', KEYS[1])
if type(incremented) == 'table' and incremented.err then
    redis.call('SREM', KEYS[3], ARGV[2])
    return redis.error_reply(incremented.err)
end
redis.call('SREM', KEYS[2], ARGV[1])
if KEYS[4] ~= nil and redis.call('EXISTS', KEYS[4]) == 1 then
    redis.call('DEL', KEYS[4])
end
return 1
