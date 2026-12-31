-- KEYS[1]: 库存的 Key，例如 "seckill:stock:1"
-- KEYS[2]: 已抢购用户集合的 Key，例如 "seckill:order:1"
-- KEYS[3]: (可选) 待确认/待恢复 Hash Key，例如 "seckill:pending:1"（field="orderId:userId", value=epochMs，O(1) 写入零跳表开销）
-- KEYS[4]: (可选) 最终对账乐观栅栏 Key，例如 "seckill:reconcile:fence:1"（仅对账窗口内存在；常规热路径不存在时只读 EXISTS，零写入、零 AOF 字节增量）
-- ARGV[1]: 当前抢券的用户 ID，例如 "1001"
-- ARGV[2]: (可选) 全局唯一订单 ID
-- ARGV[3]: (可选) 预扣时间戳(epoch ms)

-- 1. 取出库存并转成数字，如果为空或 <= 0，返回 1（代表库存不足）
local stock = tonumber(redis.call('get', KEYS[1]))
if (stock == nil or stock <= 0) then
    return 1
end

-- 2. 判断当前用户 ID 是否已经在 Set 集合里，返回 1 表示已存在，则脚本返回 2（代表重复下单）
if (redis.call('sismember', KEYS[2], ARGV[1]) == 1) then
    return 2
end

-- 3. 校验全通过！同一原子 Lua（同条 Redis AOF 事务）内完成扣库存、记用户、O(1) 落盘 pending 恢复凭据
redis.call('incrby', KEYS[1], -1)
redis.call('sadd', KEYS[2], ARGV[1])
if (KEYS[3] ~= nil and ARGV[2] ~= nil and ARGV[3] ~= nil) then
    redis.call('hset', KEYS[3], ARGV[2] .. ':' .. ARGV[1], ARGV[3])
end
-- 若恰逢最终对账在扫描窗口内，原子击碎对账栅栏，阻止对账用旧快照覆盖新流量（含 ABA 免疫）
if (KEYS[4] ~= nil and redis.call('exists', KEYS[4]) == 1) then
    redis.call('del', KEYS[4])
end

-- 4. 返回 0 代表抢券成功
return 0
