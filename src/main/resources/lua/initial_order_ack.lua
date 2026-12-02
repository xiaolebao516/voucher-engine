-- 只移除本次收到 Broker ACK 且未被退回的完整消息。
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
redis.call('HDEL', KEYS[2], ARGV[1])
return removed
