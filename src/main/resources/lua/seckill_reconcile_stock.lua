-- 静默期原子 CAS 对齐 Redis 库存，防止对账瞬间与新流入秒杀请求并发竞态
-- KEYS[1]: seckill:stock:{voucherId}
-- KEYS[2]: seckill:pending:{voucherId} (Hash)
-- ARGV[1]: 扫描期观测到的 Redis 库存字符串
-- ARGV[2]: 目标对齐值（MySQL 实际剩余库存）
-- 返回：1=CAS对齐成功，0=并发变动跳过，2=库存Key不存在跳过，3=存在在途pending跳过

if redis.call('EXISTS', KEYS[1]) == 0 then
    return 2
end
if redis.call('HLEN', KEYS[2]) > 0 then
    return 3
end
local cur = redis.call('GET', KEYS[1])
if cur ~= ARGV[1] then
    return 0
end
redis.call('SET', KEYS[1], ARGV[2])
return 1
