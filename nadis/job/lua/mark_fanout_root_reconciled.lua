-- 业务作用：在同一桶内复验完整终态后发布对账，原普通槽的完成证据决定何时能开放回收。
-- KEYS与ARGV以完整终态观察为前缀，追加roots/watch键以及稳定结果、普通槽时刻与对账意图。
-- 返回首次或已存在的对账事实，或单项拒绝，原expireAt固定。

local maximum = 9007199254740991
local keys, args = KEYS, ARGV
local total = tonumber(args[8])
if not total or total < 1 or total > 1024 or total % 1 ~= 0 or #keys ~= total + 6 or #args ~= total + 23 then
    return {'LIMIT'}
end
local root, watch = keys[1], keys[6 + total]
local base = 10 + total

-- observeTerminal 业务作用：在当前写入的同一 Lua 调用内复用原终态证据，防止普通槽复验后分片变化仍开放回收。
-- 参数说明: 无。
-- 返回：原读协议的完整终态观察或拒绝，函数本身不写状态。
local function observeTerminal()
    local KEYS, ARGV = {}, {}
    for i = 1, 5 + total do
        KEYS[i] = keys[i]
    end
    for i = 1, base do
        ARGV[i] = args[i]
    end
    -- TERMINAL_OBSERVATION
end

-- integer 业务作用：验证跨槽对账时刻和上限，歧义数字不能构成可回收证据。
-- 参数说明：
-- - text：原普通槽或冻结观察的固定控制参数。
-- 返回：规范共同非负整数，非法或超界时为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local proof = observeTerminal()
if proof[1] ~= 'OK' then
    return proof
end
if proof[3] ~= args[base + 1] or proof[6] ~= args[base + 2] then
    return {'STALE'}
end
for i = 1, 5 do
    if proof[6 + i] ~= args[base + 2 + i] then
        return {'STALE'}
    end
end
local now, reconciled, expiry = integer(proof[2]), integer(proof[5]), integer(proof[4])
local ordinaryNow, finished = integer(args[base + 8]), integer(args[base + 9])
local budget, drift, intent = integer(args[base + 10]), integer(args[base + 11]), args[base + 12]
local observed = integer(args[base + 13])
if not now or not reconciled or not expiry or not ordinaryNow or not finished or finished <= 0 or finished > ordinaryNow
        or not budget or budget <= 0 or budget > 30000 or not drift or drift > maximum - budget or not observed or observed <= 0
        or #intent ~= 64 or string.find(intent, '[^0-9a-f]') then
    return {'LIMIT'}
end
-- 对账时刻不得早于已完成的普通结果，跨节点方向差异只允许在冻结容差内成立。
if now < observed or ordinaryNow - now > drift or now - ordinaryNow > budget + drift then
    return {'CLOCK_MISMATCH'}
end
if redis.call('TYPE', watch).ok ~= 'zset' or redis.call('PTTL', watch) ~= -1 then
    return {'STORAGE_MISMATCH'}
end
local score = tonumber(redis.call('ZSCORE', watch, args[1]))
if not score or score < 0 or score > maximum or score % 1 ~= 0 then
    return {'INDEX_MISMATCH'}
end
local pendingName, completeName = 'fanoutOrdinaryReconcileIntent', 'fanoutOrdinaryReconcileCompleted'
if redis.call('HSTRLEN', root, pendingName) > 64 or redis.call('HSTRLEN', root, completeName) > 64 then
    return {'LIMIT'}
end
local pending, completed = redis.call('HGET', root, pendingName), redis.call('HGET', root, completeName)
if reconciled > 0 then
    -- 原生和本地对账的完整结果均只读采用，缺失原回收分数的部分写不能给下一轮续期或补写。
    if score ~= expiry or finished - reconciled > drift or (pending or completed) and (pending ~= intent or completed ~= intent) then
        return {'INTENT_MISMATCH'}
    end
    return {'ADOPTED', proof[5], proof[4], proof[2]}
end
if pending or completed then
    return {'INTENT_MISMATCH'}
end

-- 已完成的普通根和完整的桶终态在此汇合。先记录意图和原回收坐标，最后开放已对账状态。
redis.call('HSET', root, pendingName, intent)
redis.call('ZADD', watch, proof[4], args[1])
redis.call('HSET', root, 'reconciledAt', proof[2], completeName, intent)
return {'OK', proof[2], proof[4], proof[2]}
