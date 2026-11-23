-- 业务作用：验证尚未提交的原生取消范围，记录普通根对账并按原固定截止回收已核对的物理键。
-- KEYS：原根、watch、completion、GC、receipts、ready、leases 与计划分片。ARGV：原身份、期限和本次对账或回收证据。
-- 返回：实际终态、原对账、本批删除数与游标或固定拒绝。未建位置只推进逻辑进度。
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
local cleaning = ARGV[11] == 'CLEANUP'
local applying = writing or cleaning
local executionStart = applying and 21 or 13
if not total or total <= 0 or total > 1024 or #KEYS ~= 7 + total or #ARGV ~= executionStart - 1 + total
        or not applying and ARGV[11] ~= 'OBSERVE' then
    return {'LIMIT'}
end
local rootKind = redis.call('TYPE', root).ok
if rootKind ~= 'hash' then
    return {rootKind == 'none' and 'STALE' or 'COORDINATION'}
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
for i, expected in ipairs({'zset', 'stream', 'zset', 'zset', 'zset', 'zset'}) do
    local kind = redis.call('TYPE', KEYS[i + 1]).ok
    if kind ~= expected and (i <= 3 or kind ~= 'none') then
        return {'COORDINATION'}
    end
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
local cleanupCursor = integer(field(root, 'cleanupCursor', 16) or '0')
local snapshot = field(root, 'snapshotId', 32)
local watchAt = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if oversized or not built or built > total or not created or created <= 0 or not cutoff or cutoff <= created or not finished or finished < created
        or not expiry or not retention or expiry - finished ~= retention or retention <= 0 or field(root, 'expireAt', 16) ~= ARGV[8]
        or tonumber(redis.call('ZSCORE', gc, ARGV[1])) ~= expiry or not drift or not watchAt or watchAt < created
        or not reconciled or (reconciled > 0 and (reconciled < finished or watchAt ~= expiry))
        or not cleanupCursor or cleanupCursor > total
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
if cleanupCursor > 0 and (reconciled == 0 or now < expiry) then
    return {'UNSETTLED'}
end
local nextCursor
if cleaning then
    local observed, count = integer(ARGV[17]), integer(ARGV[18])
    local expectedReconciled, bucketAt = integer(ARGV[19]), integer(ARGV[20])
    -- 同一根的普通回填、实际到期和当前游标同时成立后，才允许删除原范围。
    if reconciled == 0 then
        return {'NOT_RECONCILED'}
    end
    if now < expiry then
        return {'NOT_DUE'}
    end
    if observed ~= cleanupCursor or expectedReconciled ~= reconciled then
        return {'STALE'}
    end
    if not count or count > total - cleanupCursor or (count == 0 and cleanupCursor < total) or not bucketAt or now < bucketAt then
        return {'LIMIT'}
    end
    nextCursor = cleanupCursor + count
end
-- 终态只采用真实分片、确切旧占位、未建位置及已证明退出的原前缀。
local refusal = inspectUncommittedCancellation(snapshot, finished, total, total, built, reason, executionStart, cleanupCursor)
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
if not applying then
    return {'OK', nowText, finishedText, ARGV[8], string.format('%.0f', reconciled), snapshot, event, builtText}
end
-- 同桶重新核对回执所绑定的原终态，避免在原事件或快照变化后回填或销毁证据。
if ARGV[13] ~= finishedText or ARGV[14] ~= snapshot or ARGV[15] ~= event or ARGV[16] ~= builtText then
    return {'INTENT_MISMATCH'}
end
if cleaning then
    -- 先持久保留清理责任，部分删除不能被下一轮解释成尚未建立的位置。
    redis.call('HSET', root, 'nativeCreationCleanupPendingAt', nowText)
    local deleted = 0
    for seq = cleanupCursor, nextCursor - 1 do
        deleted = deleted + redis.call('DEL', KEYS[8 + seq])
    end
    if nextCursor < total then
        redis.call('HSET', root, 'cleanupCursor', tostring(nextCursor))
        redis.call('HDEL', root, 'nativeCreationCleanupPendingAt')
        return {'OK', tostring(deleted), tostring(nextCursor), nowText}
    end
    -- 末批覆盖全部原位置后释放根及其索引，共享流按独立保留规则继续服务其它身份。
    redis.call('ZREM', watch, ARGV[1])
    redis.call('ZREM', gc, ARGV[1])
    redis.call('DEL', root)
    return {'COMPLETED', tostring(deleted), tostring(nextCursor), nowText}
end
local ordinaryAt, ordinaryFinished, budget, bucketAt = integer(ARGV[17]), integer(ARGV[18]), integer(ARGV[19]), integer(ARGV[20])
-- 普通结果持久后才复验跨槽时序，防止错误回执开放回收。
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
