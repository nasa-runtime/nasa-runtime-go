-- 业务作用：核对原生创建超时的同桶持久事实，普通根已完成后才发布固定回收所需的对账。
-- KEYS：原根、GC、完成流和根看门；回收时附执行索引和原分片键。ARGV：原根、时间合同及本次对账或回收坐标。
-- 返回：真实创建超时快照、完整对账或明确拒绝。缺少唯一完成事实不能授权普通根交接或回收。
local maximum = 9007199254740991
local root, gc, completion, watch = unpack(KEYS)
local oversized = false

-- field 业务作用：限制创建终态所需的原根字段大小，拒绝以无界内容扩展协调责任。
-- 参数说明：
-- - name：固定的原根字段名。
-- - bytes：原字段有界字节数。
-- 返回：有界原文本或 nil，内容超量先记录拒绝。
local function field(name, bytes)
    if redis.call('HSTRLEN', root, name) > bytes then
        oversized = true
        return nil
    end
    return redis.call('HGET', root, name) or nil
end

-- integer 业务作用：规范解析原生根与跨槽确认使用的精确非负整数。
-- 参数说明：
-- - value：规范数字字符串。
-- 返回：精确整数或 nil；不用于解释缺席的业务字段。
local function integer(value)
    if type(value) ~= 'string' or #value > 16 or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if number <= maximum then
        return number
    end
    return nil
end

local writing = ARGV[11] == 'RECONCILE'
local cleaning = ARGV[11] == 'CLEANUP'
if (not cleaning and (#KEYS ~= 4 or (writing and #ARGV ~= 19)
        or (not writing and (#ARGV ~= 11 or ARGV[11] ~= 'OBSERVE')))) or (cleaning and (#KEYS < 7 or #ARGV < 19)) then
    return {'LIMIT'}
end
for i, expected in ipairs({'hash', 'zset', 'stream', 'zset'}) do
    local kind = redis.call('TYPE', KEYS[i]).ok
    if i == 1 and kind == 'none' then
        return {'STALE'}
    end
    if kind ~= expected then
        return {'COORDINATION'}
    end
end
for index, name in ipairs({'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal'}) do
    if field(name, #ARGV[index]) ~= ARGV[index] then
        return {oversized and 'LIMIT' or 'STALE'}
    end
end
-- 未决标记可能在终态、对账或索引发布之间留下，禁止把单字段当作完整结果。
if redis.call('HEXISTS', root, 'nativeCreationTimeoutPendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCreationReconcilePendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCreationCleanupPendingAt') == 1 then
    return {'UNSETTLED'}
end
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest', 'cancelIntentDigest', 'committedAt'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'COORDINATION'}
    end
end
if field('state', 16) ~= 'FAILED' or field('errorType', 32) ~= 'FANOUT_CREATE_TIMEOUT'
        or field('resultCode', 16) ~= 'FAILED' or field('deliveryCursor', 16) ~= '0'
        or (field('cancelReason', 0) or '') ~= '' then
    return {'COORDINATION'}
end
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if field(name, 16) ~= '0' then
        return {'COORDINATION'}
    end
end
local total, expiry, retention, drift = integer(ARGV[7]), integer(ARGV[8]), integer(ARGV[9]), integer(ARGV[10])
local built = integer(field('createdShardCount', 16))
local started = integer(field('createdAt', 16))
local cutoff = integer(field('createDeadlineAt', 16))
local finished = integer(field('finishedAt', 16))
local reconciled = integer(field('reconciledAt', 16) or '0')
local snapshot = field('snapshotId', 32)
local watchAt = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if oversized or not total or total <= 0 or not built or built > total or not started or started <= 0
        or not cutoff or cutoff <= started or not finished or finished < cutoff or not expiry or not retention or retention <= 0
        or expiry <= finished or expiry - finished ~= retention or field('expireAt', 16) ~= ARGV[8]
        or tonumber(redis.call('ZSCORE', gc, ARGV[1])) ~= expiry or not drift
        or not reconciled or (reconciled > 0 and (reconciled < finished or watchAt ~= expiry))
        or (reconciled == 0 and (not watchAt or watchAt < finished))
        or not snapshot or #snapshot ~= 32 or not string.match(snapshot, '^[0-9a-f]+$') then
    return {'COORDINATION'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > maximum or now < finished or now < reconciled then
    return {'CLOCK_MISMATCH'}
end
local nowText, finishedText = string.format('%.0f', now), string.format('%.0f', finished)
local rows = redis.call('XRANGE', completion, finishedText,
    string.format('%.0f', finished + math.min(drift, now - finished)), 'COUNT', 1025)
local event
local expected = {'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[2], 'state', 'FAILED', 'errorType', 'FANOUT_CREATE_TIMEOUT'}
for _, row in ipairs(rows) do
    local fields = row[2]
    local matches = #fields == #expected
    for i, value in ipairs(expected) do
        if fields[i] ~= value then
            matches = false
            break
        end
    end
    if matches then
        if event then
            return {'COORDINATION'}
        end
        event = row[1]
    end
end
if #rows > 1024 or not event then
    return {'COORDINATION'}
end
local builtText = string.format('%.0f', built)
if (writing or cleaning) and (ARGV[12] ~= finishedText or ARGV[13] ~= snapshot or ARGV[14] ~= event or ARGV[15] ~= builtText) then
    return {'INTENT_MISMATCH'}
end
if cleaning then
    local cursor = integer(field('cleanupCursor', 16) or '0')
    local observed, count = integer(ARGV[16]), integer(ARGV[17])
    local expectedReconciled, bucketAt = integer(ARGV[18]), integer(ARGV[19])
    -- 仅清理当前真实到期且已对账的有界区间。旧游标和未提交物理坐标不能被借用。
    if reconciled == 0 then
        return {'NOT_RECONCILED'}
    end
    if now < expiry then
        return {'NOT_DUE'}
    end
    if not cursor or cursor ~= observed or expectedReconciled ~= reconciled then
        return {'STALE'}
    end
    if not count or cursor > total or count > total - cursor or (count == 0 and cursor < total)
            or not bucketAt or now < bucketAt or #ARGV ~= 19 + count then
        return {'LIMIT'}
    end
    local nextCursor = cursor + count
    local previous = nextCursor == total and cursor or 0
    if #KEYS ~= 7 + count + previous then
        return {'LIMIT'}
    end
    for i = 5, 7 do
        local kind = redis.call('TYPE', KEYS[i]).ok
        if kind ~= 'none' and kind ~= 'zset' then
            return {'STORAGE_MISMATCH'}
        end
    end
    local removable = {}
    for offset = 1, count do
        local shard = KEYS[7 + offset]
        local seq = tostring(cursor + offset - 1)
        local member = ARGV[1] .. ':' .. seq
        for i = 5, 7 do
            if redis.call('ZSCORE', KEYS[i], member) then
                return {'INDEX_MISMATCH'}
            end
        end
        local kind = redis.call('TYPE', shard).ok
        if kind == 'hash' then
            -- 未提交分片只持有初始分配。原快照、物理身份或执行证据不符时保留记录供协调。
            local names = {'fanoutId', 'rootRunId', 'snapshotId', 'schedulerQualifier', 'shardTotal', 'seq', 'shardIndex',
                'executionKey', 'state', 'assignmentEpoch', 'assignmentCount', 'attempt'}
            local values = {ARGV[1], ARGV[2], snapshot, ARGV[6], ARGV[7], seq, seq, ARGV[19 + offset], 'AWAITING_RECEIPT', '0', '1', '0'}
            for i, name in ipairs(names) do
                if redis.call('HSTRLEN', shard, name) ~= #values[i] or redis.call('HGET', shard, name) ~= values[i] then
                    return {'STORAGE_MISMATCH'}
                end
            end
            for _, name in ipairs({'inboxMessageId', 'attemptToken', 'leaseUntil', 'owner', 'finishedAt'}) do
                if redis.call('HSTRLEN', shard, name) > 0 then
                    return {'STORAGE_MISMATCH'}
                end
            end
            removable[#removable + 1] = shard
        elseif kind ~= 'none' then
            return {'STORAGE_MISMATCH'}
        end
    end
    for i = 1, previous do
        if redis.call('EXISTS', KEYS[7 + count + i]) ~= 0 then
            return {'UNSETTLED'}
        end
    end
    -- 保留真实删除未决，避免写入只执行一部分时按旧游标将缺席误当作原来未建。
    redis.call('HSET', root, 'nativeCreationCleanupPendingAt', nowText)
    for _, shard in ipairs(removable) do
        redis.call('DEL', shard)
    end
    if nextCursor < total then
        redis.call('HSET', root, 'cleanupCursor', tostring(nextCursor))
        redis.call('HDEL', root, 'nativeCreationCleanupPendingAt')
        return {'OK', tostring(#removable), tostring(nextCursor), nowText}
    end
    -- 末批验证全部原分片已经退出后撤销索引，再删除根。共享完成流沿其独立保留规则。
    redis.call('ZREM', watch, ARGV[1])
    redis.call('ZREM', gc, ARGV[1])
    redis.call('DEL', root)
    return {'COMPLETED', tostring(#removable), tostring(nextCursor), nowText}
end
if not writing then
    return {'OK', nowText, finishedText, ARGV[8], string.format('%.0f', reconciled), snapshot, event, builtText}
end
local ordinaryAt, ordinaryFinished, budget, bucketAt = integer(ARGV[16]), integer(ARGV[17]), integer(ARGV[18]), integer(ARGV[19])
-- 回到账前再次核验同一桶完成证据及普通根刚已持久完成的时序，不凭旧观察开放回收。
if not ordinaryAt or not ordinaryFinished or ordinaryAt < ordinaryFinished
        or not bucketAt or now < bucketAt or not budget or budget <= 0 or budget > 30000
        or ordinaryAt - now > drift or now - ordinaryAt > budget + drift
        or (reconciled > 0 and ordinaryFinished - reconciled > drift) then
    return {'CLOCK_MISMATCH'}
end
if reconciled > 0 then
    return {'ADOPTED', string.format('%.0f', reconciled), ARGV[8], nowText}
end
-- 按原回收截止发布看门坐标，最后关闭对账的未决标记。两次写入之间禁止原根被清理。
redis.call('HSET', root, 'nativeCreationReconcilePendingAt', nowText)
redis.call('ZADD', watch, expiry, ARGV[1])
redis.call('HSET', root, 'reconciledAt', nowText)
redis.call('HDEL', root, 'nativeCreationReconcilePendingAt')
return {'OK', nowText, ARGV[8], nowText}
