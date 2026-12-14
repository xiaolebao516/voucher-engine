-- KEYS[1]: seckill:stock:{voucherId}
-- KEYS[2]: seckill:comp:{orderId}  (幂等占位键)
-- KEYS[3]: (可选) seckill:reconcile:fence:{voucherId} (最终对账乐观栅栏)
-- ARGV[1]: 占位键过期秒数，例如 86400

-- 1. 库存 Key 不存在（券已下架被删），直接跳过，禁止复活
if (redis.call('EXISTS', KEYS[1]) == 0) then
    return 2
end

-- 2. 抢幂等标记：若该 orderId 已补偿过，直接跳过防重复加库存
if (not redis.call('SET', KEYS[2], '1', 'NX', 'EX', ARGV[1])) then
    return 1
end

-- 3. 原子回补 1 个库存，并在对账窗口内击碎对账栅栏
redis.call('INCR', KEYS[1])
if (KEYS[3] ~= nil and redis.call('EXISTS', KEYS[3]) == 1) then
    redis.call('DEL', KEYS[3])
end
return 0
