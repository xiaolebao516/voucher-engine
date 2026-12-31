-- KEYS[1]: seckill:pending:{voucherId}
-- KEYS[2]: seckill:pending:retry:{voucherId}
-- ARGV[1]: pending 成员 ("orderId:userId")
-- ARGV[2]: 退避后的新时间戳 (epochMs)
-- ARGV[3]: 是否递增重试计数 ("1"=递增并刷新 TTL，"0"=仅延后 pending 时间戳)
-- ARGV[4]: retry key TTL 秒数 (如 604800 = 7 天)
-- 仅当 pending 凭据仍存在时才递增重试计数并推迟时间戳；
-- 若已被 Confirm ACK 并发清理，则绝不复活 pending，并顺带清掉可能残余的 retry 字段。
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then
    if redis.call('EXISTS', KEYS[2]) == 1 then
        redis.call('HDEL', KEYS[2], ARGV[1])
    end
    return 0
end
local result = 1
if ARGV[3] == '1' then
    result = redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
    redis.call('EXPIRE', KEYS[2], tonumber(ARGV[4]))
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return result
