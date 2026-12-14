-- 最终对账原子提交脚本（乐观栅栏 + 原始库存快照 CAS + 集合/库存单次原子收口）：
-- 只要扫描期间集群任意节点发生过任意一次秒杀/退库/回滚/补偿写入，seckill:reconcile:fence:{v} 已被原子删除，
-- 本脚本立即返回 -1（零副作用中止），彻底杜绝「对账期间突然恢复流量」及 ABA 覆盖问题。
--
-- KEYS[1]: seckill:stock:{voucherId}
-- KEYS[2]: seckill:order:{voucherId}
-- KEYS[3]: seckill:pending:{voucherId} (Hash)
-- KEYS[4]: seckill:reconcile:fence:{voucherId}
--
-- ARGV[1]: expectedFenceToken（本次对账开始前写入的唯一 UUID）
-- ARGV[2]: expectedStockBefore（扫描开始前读取的原始 Redis 库存字符串，绝不中途重读！）
-- ARGV[3]: targetDbStock（MySQL 桶库存总和字符串）
-- ARGV[4]: finalizeFlag（"1"=单次或最后一片提交库存对齐并删除栅栏；"0"=大漂移分片中间片，仅修集合保持栅栏）
-- ARGV[5]: redisOnlyCount（紧随其后的 SREM 用户个数）
-- ARGV[6 .. 5+redisOnlyCount]: 待 SREM 的 redisOnly 用户 ID
-- ARGV[6+redisOnlyCount .. #ARGV]: 待 SADD 的 dbOnly 用户 ID
--
-- 返回值：
--   -1 = 乐观栅栏失效（对账期间有新流量/退库/补偿并发介入，零写入安全中止）
--   -2 = pending 非空（有新下单凭据进入，零写入安全中止）
--   -3 = seckill:stock 不存在（券已下架，禁止复活库存）
--   -4 = 当前 Redis 库存 != 扫描前原始快照 expectedStockBefore（并发变动，零写入安全中止）
--  >=0 = 提交成功，编码值 = (removed * 1000000 + added) * 2 + stockAligned(0/1)

if redis.call('GET', KEYS[4]) ~= ARGV[1] then
    return -1
end
if redis.call('HLEN', KEYS[3]) > 0 then
    return -2
end
if redis.call('EXISTS', KEYS[1]) == 0 then
    return -3
end
local curStock = redis.call('GET', KEYS[1])
if curStock ~= ARGV[2] then
    return -4
end

local redisOnlyCount = tonumber(ARGV[5]) or 0
local removed = 0
for i = 6, 5 + redisOnlyCount do
    removed = removed + redis.call('SREM', KEYS[2], ARGV[i])
end

local added = 0
for i = 6 + redisOnlyCount, #ARGV do
    added = added + redis.call('SADD', KEYS[2], ARGV[i])
end

local stockAligned = 0
if ARGV[4] == '1' then
    if curStock ~= ARGV[3] then
        redis.call('SET', KEYS[1], ARGV[3])
        stockAligned = 1
    end
    redis.call('DEL', KEYS[4])
end

return (removed * 1000000 + added) * 2 + stockAligned
