-- 业务作用：验证尚未提交的原生取消已核销全部原位置，并在普通根结束之后记录同一原桶的对账事实。
-- KEYS：原根、watch、completion、GC、receipts、ready、leases 与计划分片。ARGV：原身份、期限和普通结果证据。
-- 返回：实际终态证明、确认的原对账或固定拒绝。不存在的原位置无需构造持久分片结果。
local maximum = 9007199254740991
local root, watch, completion, gc, receipts, ready, leases = unpack(KEYS)
local oversized = false

-- field 业务作用：限制核对原未提交范围时读取的业务控制字段。
-- 参数说明：
-- - key：已经确认类型的原同桶记录。
-- - name：固定持久控制项。
-- - limit：该项允许的最大字节数。
-- 返回：有界原值或 nil；超量先拒绝本次候选。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：核对原创建、退出和对账时刻所用的精确持久整型。
-- 参数说明：
-- - value：有界非负十进制文本。
-- 返回：共同精确数值或 nil。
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

-- UNCOMMITTED_CANCEL_SHARDS

local total = integer(ARGV[7])
local writing = ARGV[11] == 'RECONCILE'
local executionStart = writing and 21 or 13
if not total or total <= 0 or total > 1024 or #KEYS ~= 7 + total or #ARGV ~= executionStart - 1 + total
        or not writing and ARGV[11] ~= 'OBSERVE' then
    return {'LIMIT'}
end
for i, expected in ipairs({'hash', 'zset', 'stream', 'zset', 'zset', 'zset', 'zset'}) do
    local kind = redis.call('TYPE', KEYS[i]).ok
    if kind ~= expected and (i <= 4 or kind ~= 'none') then
        return {'COORDINATION'}
    end
end
for i, name in ipairs({'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal'}) do
    if field(root, name, #ARGV[i]) ~= ARGV[i] then
        return {oversized and 'LIMIT' or 'STALE'}
    end
end
-- 终态、对账与回收之间的中断保留原控制责任，不能用混合字段取得普通根结果。
if redis.call('HEXISTS', root, 'nativeCancellationPendingCursor') == 1
        or redis.call('HEXISTS', root, 'nativeCreationTimeoutPendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCreationReconcilePendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCreationCleanupPendingAt') == 1 then
    return {'UNSETTLED'}
end
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'COORDINATION'}
    end
end
local reason = field(root, 'cancelReason', 4096) or ''
local committed = field(root, 'committedAt', 16)
local originalCursor = integer(field(root, 'cancelCursor', 16) or '0')
local phase = field(root, 'cancelledBeforeCommit', 1)
if field(root, 'state', 16) ~= 'CANCELLED' or reason ~= ARGV[12] or (committed and committed ~= '0')
        or field(root, 'deliveryCursor', 16) ~= '0' or field(root, 'cancelledCount', 16) ~= ARGV[7]
        or not originalCursor or originalCursor > total or (phase and (phase ~= '1' or originalCursor ~= total)) then
    return {'COORDINATION'}
end
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount'}) do
    if field(root, name, 16) ~= '0' then
        return {'COORDINATION'}
    end
end
local built = integer(field(root, 'createdShardCount', 16))
local created = integer(field(root, 'createdAt', 16))
local cutoff = integer(field(root, 'createDeadlineAt', 16))
local finished = integer(field(root, 'finishedAt', 16))
local expiry, retention, drift = integer(ARGV[8]), integer(ARGV[9]), integer(ARGV[10])
local reconciled = integer(field(root, 'reconciledAt', 16) or '0')
local snapshot = field(root, 'snapshotId', 32)
local watchAt = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if oversized or not built or built > total or not created or created <= 0 or not cutoff or cutoff <= created or not finished or finished < created
        or not expiry or not retention or expiry - finished ~= retention or retention <= 0 or field(root, 'expireAt', 16) ~= ARGV[8]
        or tonumber(redis.call('ZSCORE', gc, ARGV[1])) ~= expiry or not drift or not watchAt or watchAt < created
        or not reconciled or (reconciled > 0 and (reconciled < finished or watchAt ~= expiry))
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
-- 终态之后只采用原有真实分片、确切旧占位或从未建立的位置，不凭根计数授予普通回填。
local refusal = inspectUncommittedCancellation(snapshot, finished, total, total, built, reason, executionStart)
if refusal then
    return {refusal == 'UNSETTLED' and refusal or 'COORDINATION'}
end
local nowText, finishedText = string.format('%.0f', now), string.format('%.0f', finished)
local rows = redis.call('XRANGE', completion, finishedText,
    string.format('%.0f', finished + math.min(drift, now - finished)), 'COUNT', 1025)
local event
local expected = {'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[2], 'state', 'CANCELLED', 'cancelReason', reason}
for _, row in ipairs(rows) do
    local cells = row[2]
    local matches = #cells == #expected
    for i, value in ipairs(expected) do
        if cells[i] ~= value then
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
local builtText = tostring(built)
if not writing then
    return {'OK', nowText, finishedText, ARGV[8], string.format('%.0f', reconciled), snapshot, event, builtText}
end
local ordinaryAt, ordinaryFinished, budget, bucketAt = integer(ARGV[17]), integer(ARGV[18]), integer(ARGV[19]), integer(ARGV[20])
-- 普通结果持久后才复验同一原桶终态与跨槽时序，防止错误回执开放回收。
if ARGV[13] ~= finishedText or ARGV[14] ~= snapshot or ARGV[15] ~= event or ARGV[16] ~= builtText then
    return {'INTENT_MISMATCH'}
end
if not ordinaryAt or not ordinaryFinished or ordinaryAt < ordinaryFinished or not bucketAt or now < bucketAt
        or not budget or budget <= 0 or budget > 30000 or ordinaryAt - now > drift or now - ordinaryAt > budget + drift
        or (reconciled > 0 and ordinaryFinished - reconciled > drift) then
    return {'CLOCK_MISMATCH'}
end
if reconciled > 0 then
    return {'ADOPTED', string.format('%.0f', reconciled), ARGV[8], nowText}
end
-- 发布原回收时刻后才确认桶对账，半次发布保留控制责任。
redis.call('HSET', root, 'nativeCreationReconcilePendingAt', nowText)
redis.call('ZADD', watch, expiry, ARGV[1])
redis.call('HSET', root, 'reconciledAt', nowText)
redis.call('HDEL', root, 'nativeCreationReconcilePendingAt')
return {'OK', nowText, ARGV[8], nowText}
