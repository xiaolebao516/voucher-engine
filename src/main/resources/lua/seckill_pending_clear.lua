-- KEYS[1]: seckill:pending:{voucherId}
-- KEYS[2]: seckill:pending:retry:{voucherId}
-- ARGV[1..N]: 待清理的 pending 成员 ("orderId:userId")
-- 单条原子命令同时移除 pending 与对应重试计数；
-- 常态无故障时 KEYS[2] 不存在，仅多一次 O(1) EXISTS，零额外 HDEL / 零额外 AOF 写入。
if #ARGV == 0 then
    return 0
end
local removed = redis.call('HDEL', KEYS[1], unpack(ARGV))
if redis.call('EXISTS', KEYS[2]) == 1 then
    redis.call('HDEL', KEYS[2], unpack(ARGV))
end
return removed
