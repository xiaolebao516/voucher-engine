-- 仅当对账栅栏值仍等于本实例写入的 token 时才删除，防止误删其它对账会话的栅栏
-- KEYS[1]: seckill:reconcile:fence:{voucherId}
-- ARGV[1]: expectedFenceToken
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
