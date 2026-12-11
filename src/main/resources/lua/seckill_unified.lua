-- P1 合并原子脚本：单次 Redis RTT 完成「双层令牌桶限流 + 库存预扣 + 一人一单去重」。
--
-- KEYS[1]: 用户令牌桶      rate:seckill:{limit}:user:<userId>
-- KEYS[2]: 全局令牌桶      rate:seckill:{limit}:global
-- KEYS[3]: 券库存 Key      seckill:stock:<voucherId>
-- KEYS[4]: 已抢购用户集合  seckill:order:<voucherId>
--
-- ARGV[1]: userId (string)
-- ARGV[2]: rateLimitEnabled ("1" 开启限流, "0" 跳过限流)
-- ARGV[3]: userCapacity
-- ARGV[4]: userRate
-- ARGV[5]: globalCapacity
-- ARGV[6]: globalRate
--
-- 返回值约定：
--   -1 : 用户级限流拒绝 (HTTP 429, scope=USER)
--   -2 : 全局限流拒绝   (HTTP 429, scope=GLOBAL)
--    0 : 放行且预扣库存成功
--    1 : 库存不足（已抢光）
--    2 : 重复抢购（用户已在已购集合中）
--
-- 拓扑边界说明：
--   为保持与现有 warmup / rollback / refund outbox / 单元测试 100% 键名兼容，
--   本脚本未改动既有 key 命名；在仓库默认单机 Redis 下可单次原子执行。
--   若未来迁移至 Redis Cluster，4 个 key 需共享同一 Hash Tag 或拆分为两段评估。

local rateLimitEnabled = ARGV[2]

if rateLimitEnabled == '1' then
    -- 在任何写操作之前校验全部限流参数，避免脚本异常留下部分状态
    local userCapacity = tonumber(ARGV[3])
    local userRate = tonumber(ARGV[4])
    local globalCapacity = tonumber(ARGV[5])
    local globalRate = tonumber(ARGV[6])

    local function valid(v)
        return v ~= nil and v > 0 and v <= 2147483647 and v == math.floor(v)
    end

    if not valid(userCapacity) or not valid(userRate) or
       not valid(globalCapacity) or not valid(globalRate) then
        return redis.error_reply('ERR token bucket capacity and rate must be positive integers')
    end

    local time = redis.call('TIME')
    local now = tonumber(time[1]) * 1000
              + math.floor(tonumber(time[2]) / 1000)

    local function tryAcquire(key, capacity, rate)
        local tokens = tonumber(redis.call('HGET', key, 'tokens'))
        local lastTime = tonumber(redis.call('HGET', key, 'lastTime'))

        if tokens == nil or lastTime == nil then
            tokens = capacity
            lastTime = now
        end

        local currentTime = math.max(now, lastTime)
        tokens = math.min(capacity, tokens + (currentTime - lastTime) / 1000 * rate)

        local allowed = false
        if tokens >= 1 then
            tokens = tokens - 1
            allowed = true
        end

        redis.call('HSET', key, 'tokens', tokens, 'lastTime', currentTime)
        redis.call('EXPIRE', key, math.ceil(capacity / rate) + 1)
        return allowed
    end

    -- 1. 用户级令牌桶
    if not tryAcquire(KEYS[1], userCapacity, userRate) then
        return -1
    end

    -- 2. 全局级令牌桶（保持与 token_bucket.lua 一致：全局拒绝时不归还用户令牌）
    if not tryAcquire(KEYS[2], globalCapacity, globalRate) then
        return -2
    end
end

-- 3. 库存校验
local stock = tonumber(redis.call('GET', KEYS[3]))
if (stock == nil or stock <= 0) then
    return 1
end

-- 4. 一人一单去重校验
if (redis.call('SISMEMBER', KEYS[4], ARGV[1]) == 1) then
    return 2
end

-- 5. 原子扣减库存并写入已购集合
redis.call('INCRBY', KEYS[3], -1)
redis.call('SADD', KEYS[4], ARGV[1])
return 0
