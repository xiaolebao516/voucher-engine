-- KEYS: 库存、已抢购用户集合、待投递集合、投递尝试次数
-- ARGV: 用户 ID、不可变消息体、首次投递宽限毫秒数、待投递容量
local function check_type(key, expected)
    local actual = redis.call('TYPE', key).ok
    return actual == 'none' or actual == expected
end

-- Lua 的运行错误不会撤销先前的 Redis 写入。
if not check_type(KEYS[1], 'string') or not check_type(KEYS[2], 'set')
        or not check_type(KEYS[3], 'zset') or not check_type(KEYS[4], 'hash') then
    return redis.error_reply('invalid initial order key type')
end

local stock = redis.call('GET', KEYS[1])
if not stock or (tonumber(stock) and tonumber(stock) <= 0) then
    return 1
end
if not string.match(stock, '^[1-9]%d*$') or #stock > 19
        or (#stock == 19 and stock > '9223372036854775807') then
    return redis.error_reply('invalid initial order stock')
end

if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then
    return 2
end
if redis.call('ZCARD', KEYS[3]) >= tonumber(ARGV[4]) then
    return 3
end

local time = redis.call('TIME')
local due = time[1] * 1000 + math.floor(time[2] / 1000) + tonumber(ARGV[3])
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
redis.call('ZADD', KEYS[3], due, ARGV[2])

return 0
