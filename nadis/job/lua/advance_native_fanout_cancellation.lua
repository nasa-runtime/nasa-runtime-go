-- 业务作用：接续原生已提交根的取消游标，仅撤销当前未运行分片或通知实际运行者，完整聚合后发布根结果。
-- KEYS：原根、watch、completion、GC、receipts、ready、leases、原物理分片及本批目标 inbox。
-- ARGV：原身份、当前游标和看门证据、同槽动作参数、物理标识及本批目标观察。
-- 返回：本批目标、确切取消进度、完整终态或确定拒绝。取消首写未决时不重新进入本批。
local maximum = 9007199254740991
local root, watch, completion, gc, receipts, ready, leases = unpack(KEYS)
local oversized = false

-- field 业务作用：以有限的持久控制字段检查当前取消责任，业务载荷不会进入本操作。
-- 参数说明：
-- - key：已经核对物理类型的原记录。
-- - name：固定控制字段名。
-- - bytes：最大可读字节数。
-- 返回：有界字段或 nil，超量记录拒绝。
local function field(key, name, bytes)
    if redis.call('HSTRLEN', key, name) > bytes then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：约束游标、epoch、时间和聚合计数在共同精确整数范围。
-- 参数说明：
-- - value：固定持久文本。
-- 返回：规范非负整数或 nil。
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

local writing = ARGV[16] == 'APPLY'
local total, cursor, count = integer(ARGV[7]), integer(ARGV[8]), integer(ARGV[9])
if not total or total < 1 or total > 1024 or not cursor or cursor > total or not count or count > total - cursor
        or (count == 0 and cursor < total) or (not writing and ARGV[16] ~= 'OBSERVE')
        or #KEYS ~= 7 + total + (writing and count or 0) or #ARGV ~= 16 + 2 * total + (writing and count or 0) then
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
-- 已有独立 Go 取消证明时，只有原保护流可以核对并继续其部分动作。
if redis.call('HEXISTS', root, 'cancelIntentDigest') == 1
        or redis.call('HEXISTS', root, 'rootPrepareIntentDigest') == 1
        or redis.call('HEXISTS', root, 'commitIntentDigest') == 1 then
    return {'CONTRACT'}
end
local committedText = field(root, 'committedAt', 16)
if not oversized and (not committedText or committedText == '0') and not writing then
    return {'UNCOMMITTED'}
end
local committed = integer(committedText)
if not committed or committed <= 0 or field(root, 'createdShardCount', 16) ~= ARGV[7] then
    return {oversized and 'RECORD' or 'CONTRACT'}
end
for i, expected in ipairs({'zset', 'stream', 'zset', 'zset', 'zset', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[i + 1]).ok
    if actual ~= expected and (i <= 2 or actual ~= 'none') then
        return {'RECORD'}
    end
end
local due, observed, retention, rescan = integer(ARGV[11]), integer(ARGV[12]), integer(ARGV[13]), integer(ARGV[14])
local snapshot = field(root, 'snapshotId', 32)
local reason = field(root, 'cancelReason', 4096) or ''
if oversized or not due or not observed or not retention or retention <= 0 or not rescan or rescan <= 0
        or not snapshot or #snapshot ~= 32 or not string.match(snapshot, '^[0-9a-f]+$')
        or redis.call('HEXISTS', root, 'finishedAt') == 1 or redis.call('HEXISTS', root, 'expireAt') == 1
        or redis.call('ZSCORE', gc, ARGV[1]) then
    return {'RECORD'}
end
if reason ~= ARGV[10] or tonumber(redis.call('ZSCORE', watch, ARGV[1])) ~= due
        or integer(field(root, 'nextWatchAt', 16)) ~= due or integer(field(root, 'cancelCursor', 16) or '0') ~= cursor then
    return {'STALE'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < committed or now < due or now < observed or now > maximum - math.max(retention, rescan) then
    return {'RECORD'}
end
local nowText = string.format('%.0f', now)
local categories = {SUCCEEDED = 'successCount', FAILED = 'failedCount', DEAD = 'deadCount', SKIPPED = 'skippedCount', CANCELLED = 'cancelledCount'}
local counts, currentTargets, actions = {}, {}, {}
local terminal, cancelled, signalled = 0, 0, 0
for seq = 0, total - 1 do
    local shard = KEYS[8 + seq]
    local seqText = tostring(seq)
    local member = ARGV[1] .. ':' .. seqText
    local execution = ARGV[17 + seq]
    if redis.call('TYPE', shard).ok ~= 'hash' then
        return {'RECORD'}
    end
    local names = {'fanoutId', 'rootRunId', 'snapshotId', 'schedulerQualifier', 'shardTotal', 'seq', 'shardIndex', 'executionKey'}
    local values = {ARGV[1], ARGV[2], snapshot, ARGV[6], ARGV[7], seqText, seqText, execution}
    for i, name in ipairs(names) do
        if field(shard, name, #values[i]) ~= values[i] then
            return {'RECORD'}
        end
    end
    local state = field(shard, 'state', 32)
    local receiptScore = redis.call('ZSCORE', receipts, member)
    local readyScore = redis.call('ZSCORE', ready, member)
    local leaseScore = redis.call('ZSCORE', leases, member)
    local owner = field(shard, 'owner', 386) or ''
    local leaseText = field(shard, 'leaseUntil', 16) or ''
    local lease = leaseText == '' and 0 or integer(leaseText)
    if not lease then
        return {'RECORD'}
    end
    local category = categories[state]
    if category then
        local finished = integer(field(shard, 'finishedAt', 16))
        if not finished or finished <= 0 or finished > now or owner ~= '' or lease ~= 0 or receiptScore or readyScore or leaseScore then
            return {'RECORD'}
        end
        counts[category] = (counts[category] or 0) + 1
        terminal = terminal + 1
    elseif state ~= 'RUNNING' and state ~= 'AWAITING_RECEIPT' and state ~= 'RECEIVED' and state ~= 'AWAITING_CAPABILITY' then
        return {'RECORD'}
    end
    if seq >= cursor and seq < cursor + count then
        local offset = seq - cursor + 1
        local target = field(shard, 'targetNodeIdentity', 257) or ''
        local startup = field(shard, 'targetStartupId', 128) or ''
        local epochText = field(shard, 'assignmentEpoch', 16)
        local epoch = integer(epochText)
        local attempt = integer(field(shard, 'attempt', 16))
        if not epoch or not attempt or (target == '') ~= (startup == '') then
            return {'RECORD'}
        end
        currentTargets[offset] = target
        if writing and ARGV[16 + 2 * total + offset] ~= target then
            return {'STALE'}
        end
        if state == 'RUNNING' then
            local token = integer(field(shard, 'attemptToken', 16))
            local cancelledAt = integer(field(shard, 'cancelRequestedAt', 16) or '0')
            if target == '' or owner ~= target .. ':' .. startup or not token or token <= 0 or attempt <= 0
                    or not cancelledAt or cancelledAt > now or lease <= 0 or tonumber(leaseScore) ~= lease or receiptScore or readyScore then
                return {'RECORD'}
            end
            if cancelledAt == 0 then
                actions[offset] = {shard, 'SIGNAL'}
                signalled = signalled + 1
            end
        elseif not category then
            local message = field(shard, 'inboxMessageId', 41) or ''
            if owner ~= '' or lease ~= 0 or leaseScore or (message ~= '' and target == '') then
                return {'RECORD'}
            end
            if state == 'AWAITING_RECEIPT' then
                local receiptAt = integer(field(shard, 'receiptDeadlineAt', 16) or '0')
                if readyScore or not receiptAt or (message == '' and (receiptScore or receiptAt ~= 0))
                        or (message ~= '' and (receiptAt <= 0 or tonumber(receiptScore) ~= receiptAt)) then
                    return {'RECORD'}
                end
            elseif state == 'RECEIVED' then
                local visibleAt = integer(field(shard, 'startVisibleAt', 16))
                if receiptScore or not visibleAt or visibleAt <= 0 or tonumber(readyScore) ~= visibleAt or message == '' then
                    return {'RECORD'}
                end
            elseif message ~= '' or receiptScore or readyScore then
                return {'RECORD'}
            end
            local inbox, ack
            if writing and message ~= '' then
                inbox = KEYS[7 + total + offset]
                if redis.call('TYPE', inbox).ok ~= 'stream' or not string.match(message, '^[0-9]+%-[0-9]+$') then
                    return {'RECORD'}
                end
                local found = redis.call('XRANGE', inbox, message, message, 'COUNT', 1)
                local expected = {'fanoutId', ARGV[1], 'seq', seqText, 'assignmentEpoch', epochText,
                    'shardRunId', ARGV[17 + total + seq], 'schedulerQualifier', ARGV[6]}
                if #found ~= 1 or found[1][1] ~= message or #found[1][2] ~= #expected then
                    return {'RECORD'}
                end
                for i, value in ipairs(expected) do
                    if found[1][2][i] ~= value then
                        return {'RECORD'}
                    end
                end
                -- 先确认共同消费组是否存在。无组时兼容后端的错误格式不同，不能依赖错误文本开放撤销。
                local groups = redis.call('XINFO', 'GROUPS', inbox)
                if type(groups) ~= 'table' or #groups > 1024 then
                    return {'RECORD'}
                end
                for _, group in ipairs(groups) do
                    local name
                    for i = 1, #group, 2 do
                        if group[i] == 'name' then
                            name = group[i + 1]
                        end
                    end
                    if type(name) ~= 'string' then
                        return {'RECORD'}
                    end
                    ack = ack or name == ARGV[15]
                end
            end
            actions[offset] = {shard, 'CANCEL', member, inbox, message, ack}
            cancelled = cancelled + 1
        end
    end
end
for _, category in pairs(categories) do
    if integer(field(root, category, 16)) ~= (counts[category] or 0) then
        return {'RECORD'}
    end
end
if oversized then
    return {'RECORD'}
end
if not writing then
    return {'TARGETS', currentTargets}
end
-- 当前桶在进入本调用之前已关闭新执行。先持久本批未决，再改变最小范围的原信号、收件和结果。
redis.call('HSET', root, 'nativeCancellationPendingCursor', ARGV[8])
if reason == '' then
    reason = 'CANCEL_REQUESTED'
    redis.call('HSET', root, 'cancelReason', reason)
end
for offset = 1, count do
    local action = actions[offset]
    if action then
        local shard = action[1]
        if action[2] == 'SIGNAL' then
            redis.call('HSET', shard, 'cancelRequestedAt', nowText)
        else
            if action[4] then
                if action[6] then
                    redis.call('XACK', action[4], ARGV[15], action[5])
                end
                redis.call('XDEL', action[4], action[5])
            end
            redis.call('ZREM', receipts, action[3])
            redis.call('ZREM', ready, action[3])
            redis.call('HSET', shard, 'state', 'CANCELLED', 'finishedAt', nowText,
                'resultCode', 'CANCELLED', 'errorType', reason, 'owner', '', 'leaseUntil', '')
        end
    end
end
redis.call('HSET', root, 'cancelledCount', tostring((counts.cancelledCount or 0) + cancelled))
local nextCursor = cursor + count
local state, expiry = 'CANCELLING', '0'
if nextCursor == total and terminal + cancelled == total then
    state, expiry = 'CANCELLED', string.format('%.0f', now + retention)
    -- 只有全部真实物理结果已退出时，才持久终态、完成事件及回收期限。
    redis.call('HSET', root, 'state', state, 'finishedAt', nowText, 'expireAt', expiry)
    redis.call('ZADD', gc, expiry, ARGV[1])
    redis.call('XADD', completion, 'MAXLEN', '~', 100000, '*', 'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1],
        'rootRunId', ARGV[2], 'state', state, 'cancelReason', reason)
else
    local nextAt = nowText
    if nextCursor == total then
        -- 仍有实际 owner 或尚待撤销的分片时保留 CANCELLING，以最小扫描间隔重新检查原物理范围。
        nextCursor, nextAt = 0, string.format('%.0f', now + rescan)
    end
    redis.call('HSET', root, 'cancelCursor', tostring(nextCursor), 'nextWatchAt', nextAt)
    redis.call('ZADD', watch, nextAt, ARGV[1])
end
redis.call('HDEL', root, 'nativeCancellationPendingCursor')
return {'OK', state, tostring(nextCursor), expiry, tostring(cancelled), tostring(signalled), nowText}
