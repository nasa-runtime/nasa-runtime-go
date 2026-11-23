-- 业务作用：接续原生根提交前的取消。已建分片按原身份收敛，未建位置只推进逻辑游标。
-- KEYS：原根、看门、完成、GC、回执、Ready、租约及全部计划分片。ARGV沿原生取消范围和观察合同。
-- 返回：已确认的有界取消范围、根终态或固定拒绝；部分写入保留原未决。
local maximum = 9007199254740991
local root, watch, completion, gc, receipts, ready, leases = unpack(KEYS)
local oversized = false

-- field 业务作用：只读取有界原生身份及创建控制字段，避免为取消解释业务载荷。
-- 参数说明：
-- - key：核对过物理类型的原生记录。
-- - name：固定字段名。
-- - limit：允许读取的最大字节数。
-- 返回：有界文本或 nil，字段超量时保持拒绝标志。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：保持原创建截止、游标和计数的精确整数表示。
-- 参数说明：
-- - value：规范数字文本。
-- 返回：共同精确非负数或 nil。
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

local total, cursor, count = integer(ARGV[7]), integer(ARGV[8]), integer(ARGV[9])
if not total or total < 1 or total > 1024 or not cursor or cursor > total or not count or count > total - cursor
        or (count == 0 and cursor < total) or ARGV[16] ~= 'OBSERVE' or #KEYS ~= 7 + total or #ARGV ~= 16 + 2 * total then
    return {'RECORD'}
end
local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {'STALE'}
end
if kind ~= 'hash' then
    return {'RECORD'}
end
for i, name in ipairs({'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal'}) do
    if field(root, name, #ARGV[i]) ~= ARGV[i] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
if redis.call('HEXISTS', root, 'nativeCancellationPendingCursor') == 1
        or redis.call('HEXISTS', root, 'nativeDeliveryPendingCursor') == 1 then
    return {'UNSETTLED'}
end
if field(root, 'state', 32) ~= 'CANCELLING' then
    return {oversized and 'RECORD' or 'STALE'}
end
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'CONTRACT'}
    end
end
local committed = field(root, 'committedAt', 16)
local created = integer(field(root, 'createdAt', 16))
local cutoff = integer(field(root, 'createDeadlineAt', 16))
local built = integer(field(root, 'createdShardCount', 16))
local snapshot = field(root, 'snapshotId', 32)
local reason = field(root, 'cancelReason', 4096) or ''
if oversized or (committed and committed ~= '0') or not created or created <= 0 or not cutoff or cutoff <= created
        or not built or built > total or not snapshot or #snapshot ~= 32 or not string.match(snapshot, '^[0-9a-f]+$')
        or field(root, 'deliveryCursor', 16) ~= '0' or redis.call('HEXISTS', root, 'finishedAt') == 1
        or redis.call('HEXISTS', root, 'expireAt') == 1 then
    return {'RECORD'}
end
for i, expected in ipairs({'zset', 'stream', 'zset', 'zset', 'zset', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[i + 1]).ok
    if actual ~= expected and (i == 1 or actual ~= 'none') then
        return {'RECORD'}
    end
end
local due, observed, retention = integer(ARGV[11]), integer(ARGV[12]), integer(ARGV[13])
if not due or not observed or not retention or retention <= 0 or redis.call('ZSCORE', gc, ARGV[1]) then
    return {'RECORD'}
end
if reason ~= ARGV[10] or tonumber(redis.call('ZSCORE', watch, ARGV[1])) ~= due or integer(field(root, 'nextWatchAt', 16)) ~= due
        or integer(field(root, 'cancelCursor', 16) or '0') ~= cursor then
    return {'STALE'}
end
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount'}) do
    if field(root, name, 16) ~= '0' then
        return {'RECORD'}
    end
end
if integer(field(root, 'cancelledCount', 16)) ~= cursor then
    return {'RECORD'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < created or now < due or now < observed or now > maximum - retention then
    return {'RECORD'}
end

local realCount, actions = 0, {}
for seq = 0, total - 1 do
    local shard = KEYS[8 + seq]
    local coordinate = tostring(seq)
    local member = ARGV[1] .. ':' .. coordinate
    if redis.call('ZSCORE', receipts, member) or redis.call('ZSCORE', ready, member) or redis.call('ZSCORE', leases, member) then
        -- 尚未提交的范围不能出现实际执行索引，不能以空位置解释它们的来源。
        return {'UNSETTLED'}
    end
    local shardKind = redis.call('TYPE', shard).ok
    if shardKind == 'hash' then
        local state = field(shard, 'state', 32)
        local finished = integer(field(shard, 'finishedAt', 16))
        local previous = seq < cursor
        if previous and (state ~= 'CANCELLED' or not finished or finished <= 0 or finished > now
                or field(shard, 'resultCode', 16) ~= 'CANCELLED' or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 0) ~= '') then
            return {'RECORD'}
        end
        if not previous and (state ~= 'AWAITING_RECEIPT' or field(shard, 'finishedAt', 16)) then
            return {'RECORD'}
        end
        local storedID = field(shard, 'fanoutId', 32)
        if previous and not storedID then
            -- 原生旧取消可能为未建位置写入最小终态。仅采用确切的旧形态，不让它代表已有实际分片。
            if redis.call('HLEN', shard) ~= 6 or field(shard, 'errorType', 4096) ~= reason then
                return {'RECORD'}
            end
        else
            local expected = {ARGV[1], ARGV[2], snapshot, ARGV[6], ARGV[7], coordinate, coordinate, ARGV[17 + seq], '0', '1', '0'}
            local names = {'fanoutId', 'rootRunId', 'snapshotId', 'schedulerQualifier', 'shardTotal', 'seq', 'shardIndex',
                'executionKey', 'assignmentEpoch', 'assignmentCount', 'attempt'}
            for i, name in ipairs(names) do
                if field(shard, name, #expected[i]) ~= expected[i] then
                    return {'RECORD'}
                end
            end
            for _, name in ipairs({'owner', 'leaseUntil', 'inboxMessageId', 'attemptToken', 'startVisibleAt', 'receiptDeadlineAt'}) do
                if redis.call('HSTRLEN', shard, name) > 0 then
                    return {'RECORD'}
                end
            end
            realCount = realCount + 1
            if not previous and seq < cursor + count then
                actions[#actions + 1] = shard
            end
        end
    elseif shardKind ~= 'none' then
        return {'RECORD'}
    end
end
if oversized or realCount ~= built then
    return {'RECORD'}
end
local nowText = string.format('%.0f', now)
-- 根此前已关闭执行，先持久未决标记，再核销本批真实分片与从未建立的逻辑位置。
redis.call('HSET', root, 'nativeCancellationPendingCursor', ARGV[8])
local actionReason = reason == '' and 'CANCEL_REQUESTED' or reason
for _, shard in ipairs(actions) do
    redis.call('HSET', shard, 'state', 'CANCELLED', 'finishedAt', nowText,
        'resultCode', 'CANCELLED', 'errorType', actionReason, 'owner', '', 'leaseUntil', '')
end
local nextCursor = cursor + count
redis.call('HSET', root, 'cancelledCount', tostring(nextCursor), 'cancelCursor', tostring(nextCursor))
local finalState, expiry = 'CANCELLING', '0'
if nextCursor == total then
    finalState, expiry = 'CANCELLED', string.format('%.0f', now + retention)
    -- 最末范围完整后发布根终态。未建位置只有逻辑取消结果，持久化真实物理范围保持原样。
    redis.call('HSET', root, 'state', finalState, 'finishedAt', nowText, 'expireAt', expiry, 'cancelledBeforeCommit', '1')
    redis.call('ZADD', gc, expiry, ARGV[1])
    redis.call('XADD', completion, 'MAXLEN', '~', 100000, '*', 'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1],
        'rootRunId', ARGV[2], 'state', finalState, 'cancelReason', reason)
else
    redis.call('HSET', root, 'nextWatchAt', nowText)
    redis.call('ZADD', watch, now, ARGV[1])
end
redis.call('HDEL', root, 'nativeCancellationPendingCursor')
return {'OK', finalState, tostring(nextCursor), expiry, tostring(count), '0', nowText}
