-- KEYS: 待投递集合、投递尝试次数
-- ARGV[1]: 本次扫描最多认领的消息数
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local batch = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'LIMIT', 0, ARGV[1])
for _, payload in ipairs(batch) do
    local attempt = redis.call('HINCRBY', KEYS[2], payload, 1)
    -- 认领后仍保留记录，进程崩溃或没有有效 ACK 时可再次投递。
    local delay = math.min(60000, 5000 * 2 ^ math.min(attempt - 1, 4))
    redis.call('ZADD', KEYS[1], now + delay, payload)
end
return batch
