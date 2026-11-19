-- 业务作用：在原取消保护内按固定动作修订取消完整现有分片，运行中业务只接收协作信号，根继续保持CANCELLING。
-- KEYS保留原共同七键及逐片shard/inbox；ARGV保留原七参数，追加原保护十七参数、协议、字节预算、完整观察JSON和动作摘要。
-- 返回单项确定拒绝或完整动作回执；部分动作不自动补写，历史采用不清节点未决或证明业务已退出。
local maximum = 9007199254740991
local count, cursor = tonumber(ARGV[5]), tonumber(ARGV[4])
local budget = tonumber(ARGV[26])
if #ARGV ~= 28 or not count or count < 0 or count > 1024 or count ~= math.floor(count)
        or not cursor or cursor < 0 or cursor > 1024 or cursor ~= math.floor(cursor)
        or #KEYS ~= 7 + count * 2 or not budget or budget <= 0 or budget > 33554432
        or string.len(ARGV[27]) > budget or string.len(ARGV[28]) ~= 64
        or not string.match(ARGV[28], '^[0-9a-f]+$') then
    return {'LIMIT'}
end
local decoded, expected = pcall(cjson.decode, ARGV[27])
if not decoded or type(expected) ~= 'table' or type(expected.Root) ~= 'table'
        or type(expected.Action) ~= 'table' or type(expected.Shards) ~= 'table'
        or type(expected.Keys) ~= 'table' or type(expected.Arguments) ~= 'table'
        or #expected.Shards ~= count or #expected.Keys ~= #KEYS or #expected.Arguments ~= 7
        or expected.Start ~= cursor or expected.Count ~= count then
    return {'LIMIT'}
end
for index, key in ipairs(KEYS) do
    if expected.Keys[index] ~= key then
        return {'IDENTITY_MISMATCH'}
    end
end
for index = 1, 7 do
    if expected.Arguments[index] ~= ARGV[index] then
        return {'IDENTITY_MISMATCH'}
    end
end
local total, rescan = tonumber(ARGV[17]), tonumber(ARGV[7])
if not total or total < 0 or total > 1024 or total ~= math.floor(total)
        or cursor > total or count > total - cursor or (count == 0 and cursor < total)
        or not rescan or rescan <= 0 or rescan > maximum or rescan ~= math.floor(rescan)
        or ARGV[1] ~= ARGV[8] or ARGV[2] ~= ARGV[23] or ARGV[6] ~= 'redis-job-fanout'
        or expected.Root.ShardTotal ~= total or expected.Root.CancelCursor ~= cursor
        or type(expected.Action.Revision) ~= 'number' or expected.Action.Revision < 0
        or expected.Action.Revision >= maximum or expected.Action.Revision ~= math.floor(expected.Action.Revision) then
    return {'LIMIT'}
end
local rootType = redis.call('TYPE', KEYS[1]).ok
if rootType == 'none' then
    return {'NOT_FOUND'}
end
-- 全部固定键先核对类型与保护寿命，尾部索引损坏不能在撤销前部分片后才暴露。
for index, key in ipairs(KEYS) do
    local kind = redis.call('TYPE', key).ok
    local valid = index == 1 and kind == 'hash'
        or index == 2 and kind == 'zset'
        or index == 3 and (kind == 'none' or kind == 'stream')
        or index >= 4 and index <= 7 and (kind == 'none' or kind == 'zset')
        or index >= 8 and index % 2 == 0 and kind == 'hash'
        or index >= 8 and index % 2 == 1 and (kind == 'none' or kind == 'stream')
    if not valid then
        if index >= 8 and index % 2 == 0 and kind == 'none' then
            return {'INCOMPLETE'}
        end
        return {'STORAGE_MISMATCH'}
    end
    if (index <= 2 or index >= 5) and kind ~= 'none' and redis.call('PTTL', key) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local failure
local used = 0

-- field 业务作用：只读取原根和分片白名单控制，参数正文和损坏大字段不能扩大取消工作。
-- 参数说明：
-- - key：已确认类型的原控制HASH。
-- - name：固定控制字段。
-- - limit：当前字段独立字节上限。
-- 返回：原文本或缺席nil；字段或累计元数据超量记录LIMIT，首写前整体拒绝。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：拒绝缺席、歧义或越界的根控制数值，不能补零制造取消进度。
-- 参数说明：
-- - name：原根必须存在的固定整数名。
-- 返回：规范非负共同整数；不成立记录STORAGE_MISMATCH，不写入。
local function integer(name)
    local text = field(KEYS[1], name, 16)
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local contract = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createDeadlineAt', 'schedulerQualifier'}
for index, name in ipairs(contract) do
    if field(KEYS[1], name, string.len(ARGV[index + 7])) ~= ARGV[index + 7] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
if field(KEYS[1], 'state', 32) ~= 'CANCELLING' then
    return {failure or 'NOT_CANCELLING'}
end
if field(KEYS[1], 'cancelReason', 4096) ~= ARGV[23] or field(KEYS[1], 'cancelIntentDigest', 64) ~= ARGV[24] then
    return {failure or 'INTENT_MISMATCH'}
end
if field(KEYS[1], 'snapshotId', 32) ~= expected.SnapshotID then
    return {failure or 'IDENTITY_MISMATCH'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or now < expected.RedisNow then
    return {'CLOCK_MISMATCH'}
end
local protectedAt, observedCursor = integer('cancelProtectedAt'), integer('cancelCursor')
local nextWatch, created = integer('nextWatchAt'), integer('createdShardCount')
local counts, terminal = {}, 0
for index, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    counts[index] = integer(name)
    terminal = terminal + counts[index]
end
if failure then
    return {failure}
end
if protectedAt ~= expected.ProtectedAt or protectedAt <= 0 or protectedAt > now or created ~= expected.CreatedShardCount
        or created > total or terminal > total or nextWatch < protectedAt
        or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= nextWatch then
    return {'STORAGE_MISMATCH'}
end
local actionNames = {'cancelActionRevision', 'cancelActionPendingDigest', 'cancelActionCompletedDigest',
    'cancelActionStartedAt', 'cancelActionCompletedAt', 'cancelActionStart', 'cancelActionCount',
    'cancelActionNextCursor', 'cancelActionNextWatchAt', 'cancelActionCancelled', 'cancelActionSignalled'}
local action, present = {}, 0
for index, name in ipairs(actionNames) do
    action[index] = field(KEYS[1], name, (index == 2 or index == 3) and 64 or 16) or false
    if action[index] then
        present = present + 1
    end
end
if failure then
    return {failure}
end
local revision = 0
if present ~= 0 then
    if present ~= #actionNames or action[2] ~= action[3] or string.len(action[2]) ~= 64
            or not string.match(action[2], '^[0-9a-f]+$') then
        return {'STORAGE_MISMATCH'}
    end
    for _, index in ipairs({1, 4, 5, 6, 7, 8, 9, 10, 11}) do
        local value = tonumber(action[index])
        if not value or value > maximum or (action[index] ~= '0' and not string.match(action[index], '^[1-9][0-9]*$')) then
            return {'STORAGE_MISMATCH'}
        end
    end
    revision = tonumber(action[1])
    if revision <= 0 or tonumber(action[4]) < protectedAt or tonumber(action[5]) < tonumber(action[4])
            or tonumber(action[5]) > now or tonumber(action[6]) > total
            or tonumber(action[7]) > total - tonumber(action[6])
            or (tonumber(action[7]) == 0 and tonumber(action[6]) < total)
            or tonumber(action[10]) > tonumber(action[7]) or tonumber(action[11]) > tonumber(action[7]) - tonumber(action[10])
            or tonumber(action[8]) ~= (tonumber(action[6]) + tonumber(action[7]) < total and tonumber(action[6]) + tonumber(action[7]) or 0)
            or tonumber(action[8]) ~= observedCursor or tonumber(action[9]) ~= nextWatch or nextWatch < tonumber(action[5]) then
        return {'STORAGE_MISMATCH'}
    end
end
local adopted = revision == expected.Action.Revision + 1 and present ~= 0 and action[3] == ARGV[28]
if not adopted and revision ~= expected.Action.Revision then
    return {'STALE'}
end
local appliedAt = adopted and tonumber(action[4]) or now
local nextCursor = cursor + count < total and cursor + count or 0
if nextCursor == 0 and appliedAt > maximum - rescan then
    return {'LIMIT'}
end
local actionWatch = nextCursor == 0 and appliedAt + rescan or appliedAt
if adopted then
    if tonumber(action[5]) ~= appliedAt or tonumber(action[6]) ~= cursor or tonumber(action[7]) ~= count
            or observedCursor ~= nextCursor or nextWatch ~= actionWatch then
        return {'STORAGE_MISMATCH'}
    end
else
    -- 同游标不足以授权新动作，最后完整修订及其全部原材料必须与冻结观察一致。
    if observedCursor ~= cursor or nextWatch ~= expected.NextWatchAt then
        return {'STALE'}
    end
    if revision ~= 0 then
        local expectedAction = {expected.Action.Revision, expected.Action.IntentDigest, expected.Action.IntentDigest,
            expected.Action.StartedAt, expected.Action.CompletedAt, expected.Action.Start, expected.Action.Count,
            expected.Action.NextCursor, expected.Action.NextWatchAt, expected.Action.Cancelled, expected.Action.Signalled}
        for index, value in ipairs(expectedAction) do
            if index == 2 or index == 3 then
                if action[index] ~= value then
                    return {'STALE'}
                end
            elseif tonumber(action[index]) ~= value then
                return {'STALE'}
            end
        end
    end
end
local terminalStates = {
    SUCCEEDED = true,
    FAILED = true,
    DEAD = true,
    SKIPPED = true,
    CANCELLED = true
}
local activeStates = {
    AWAITING_RECEIPT = true,
    RECEIVED = true,
    RETRY_WAIT = true,
    AWAITING_CAPABILITY = true
}
local rowNames = {'seq', 'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision',
    'assignmentEpoch', 'assignmentCount', 'state', 'attempt', 'attemptToken', 'owner', 'leaseUntil',
    'inboxMessageId', 'originExecutorId', 'receiptRetryCount', 'readyWakeupCount', 'cancelRequestedAt', 'finishedAt', 'resultCode'}
local properties = {'Seq', 'ExecutionKey', 'TargetNodeIdentity', 'TargetStartupID', 'TargetHeartbeatRevision',
    'AssignmentEpoch', 'AssignmentCount', 'State', 'Attempt', 'AttemptToken', 'Owner', 'LeaseUntil',
    'InboxMessageID', 'OriginExecutorID', 'ReceiptRetryCount', 'ReadyWakeupCount', 'CancelRequestedAt', 'FinishedAt', 'ResultCode'}
local limits = {16, 512, 257, 128, 16, 16, 16, 32, 16, 16, 386, 16, 41, 386, 16, 16, 16, 16, 32}
local cancelled, signalled = 0, 0
for index, row in ipairs(expected.Shards) do
    if row.Exists ~= true then
        return {'INCOMPLETE'}
    end
    local key, inbox = KEYS[6 + index * 2], KEYS[7 + index * 2]
    if row.Seq ~= cursor + index - 1 then
        return {'IDENTITY_MISMATCH'}
    end
    if field(key, 'schedulerQualifier', 128) ~= ARGV[22] then
        return {failure or 'SOURCE_MISMATCH'}
    end
    if field(key, 'protocolVersion', 16) ~= ARGV[25] then
        return {failure or 'PROTOCOL_MISMATCH'}
    end
    for _, item in ipairs({{'fanoutId', ARGV[8]}, {'rootRunId', ARGV[9]}, {'workerName', ARGV[13]},
            {'contractRevision', ARGV[14]}, {'schemaId', ARGV[15]}, {'wireCodec', ARGV[16]},
            {'shardTotal', ARGV[17]}, {'snapshotId', expected.SnapshotID}, {'shardIndex', string.format('%.0f', row.Seq)}}) do
        if field(key, item[1], string.len(item[2])) ~= item[2] then
            return {failure or 'IDENTITY_MISMATCH'}
        end
    end
    local running, active = row.State == 'RUNNING', activeStates[row.State] == true
    if not running and not active and not terminalStates[row.State] then
        return {'STORAGE_MISMATCH'}
    end
    if row.CancelRequestedAt > appliedAt or running and (row.Attempt <= 0 or row.AttemptToken <= 0 or row.Owner == '' or row.LeaseUntil <= 0)
            or not running and (row.Owner ~= '' or row.LeaseUntil ~= 0) then
        return {'STORAGE_MISMATCH'}
    end
    if running then
        signalled = signalled + 1
    elseif active then
        cancelled = cancelled + 1
    end
    for offset, name in ipairs(rowNames) do
        local value = row[properties[offset]]
        if adopted and active then
            if name == 'state' or name == 'resultCode' then
                value = 'CANCELLED'
            elseif name == 'finishedAt' then
                value = appliedAt
            end
        elseif adopted and running and name == 'cancelRequestedAt' then
            value = row.CancelRequestedAt > 0 and row.CancelRequestedAt or appliedAt
        end
        local raw = field(key, name, limits[offset])
        if type(value) == 'number' then
            -- 原重试完成保留空文本租约；仅首次取消该完整闲置历史时按零值解释，历史采用仍要求动作已写入的规范控制。
            local idleRetryLease = not adopted and name == 'leaseUntil' and value == 0 and raw == ''
                and row.State == 'RECEIVED' and row.Attempt > 0 and row.AttemptToken > 0 and row.ResultCode == 'RETRY'
            if raw ~= string.format('%.0f', value) and not (value == 0 and not raw) and not idleRetryLease then
                return {failure or (offset <= 2 and 'IDENTITY_MISMATCH' or 'STALE')}
            end
        elseif (raw or '') ~= (value or '') then
            return {failure or (offset <= 2 and 'IDENTITY_MISMATCH' or 'STALE')}
        end
    end
    if failure then
        return {failure}
    end
    local member = ARGV[1] .. ':' .. string.format('%.0f', row.Seq)
    local lease = tonumber(redis.call('ZSCORE', KEYS[7], member))
    if running and lease ~= row.LeaseUntil or not running and lease then
        return {'STORAGE_MISMATCH'}
    end
    if adopted and active then
        if field(key, 'cancelBatchIntentDigest', 64) ~= ARGV[28]
                or redis.call('ZSCORE', KEYS[5], member) or redis.call('ZSCORE', KEYS[6], member) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        -- 存在的共享Stream不能在不读取任意消息正文时证明原消息消失，保守拒绝历史采用而不重新删除。
        if row.InboxMessageID ~= '' and redis.call('TYPE', inbox).ok ~= 'none' then
            return {'ADOPTION_UNAVAILABLE'}
        end
    end
end
if failure then
    return {failure}
end
local expectedCounts = {expected.SuccessCount, expected.FailedCount, expected.DeadCount, expected.SkippedCount, expected.CancelledCount + (adopted and cancelled or 0)}
for index, value in ipairs(expectedCounts) do
    if counts[index] ~= value then
        return {'STALE'}
    end
end
if not adopted and cancelled > total - terminal then
    return {'STORAGE_MISMATCH'}
end
if adopted then
    if tonumber(action[10]) ~= cancelled or tonumber(action[11]) ~= signalled then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', action[1], ARGV[4], ARGV[5], action[8], action[4], action[9], action[10], action[11], string.format('%.0f', now)}
end
-- 原根已经封闭新执行权；先固定本次意图，后续任何意外都留下无法被新请求自动补齐的部分动作。
redis.call('HSET', KEYS[1], 'cancelActionPendingDigest', ARGV[28], 'cancelActionStartedAt', string.format('%.0f', now))
for index, row in ipairs(expected.Shards) do
    local key, inbox = KEYS[6 + index * 2], KEYS[7 + index * 2]
    if row.State == 'RUNNING' then
        if row.CancelRequestedAt == 0 then
            -- 协作取消不撤销真实owner或租约，重复扫描也不重置首次取消起点。
            redis.call('HSET', key, 'cancelRequestedAt', string.format('%.0f', now))
        end
    elseif activeStates[row.State] then
        if row.InboxMessageID ~= '' and redis.call('TYPE', inbox).ok == 'stream' then
            local ack = redis.pcall('XACK', inbox, ARGV[6], row.InboxMessageID)
            if type(ack) == 'table' and ack.err and not string.match(ack.err, '^NOGROUP') then
                return redis.error_reply('ERR cancellation message acknowledgement unavailable')
            end
            redis.call('XDEL', inbox, row.InboxMessageID)
        end
        local member = ARGV[1] .. ':' .. string.format('%.0f', row.Seq)
        redis.call('ZREM', KEYS[5], member)
        redis.call('ZREM', KEYS[6], member)
        redis.call('ZREM', KEYS[7], member)
        redis.call('HSET', key, 'state', 'CANCELLED', 'finishedAt', string.format('%.0f', now),
            'resultCode', 'CANCELLED', 'errorType', 'CANCELLED', 'owner', '', 'leaseUntil', '0', 'cancelBatchIntentDigest', ARGV[28])
    end
end
-- watch先于完整动作发布；后部异常保留CANCELLING与未完成意图，不能通过回退cursor掩盖已发生副作用。
redis.call('ZADD', KEYS[2], actionWatch, ARGV[1])
redis.call('HSET', KEYS[1], 'cancelCursor', string.format('%.0f', nextCursor), 'nextWatchAt', string.format('%.0f', actionWatch),
    'cancelledCount', string.format('%.0f', counts[5] + cancelled), 'cancelActionRevision', string.format('%.0f', revision + 1),
    'cancelActionPendingDigest', ARGV[28], 'cancelActionCompletedDigest', ARGV[28],
    'cancelActionStartedAt', string.format('%.0f', now), 'cancelActionCompletedAt', string.format('%.0f', now),
    'cancelActionStart', ARGV[4], 'cancelActionCount', ARGV[5], 'cancelActionNextCursor', string.format('%.0f', nextCursor),
    'cancelActionNextWatchAt', string.format('%.0f', actionWatch), 'cancelActionCancelled', string.format('%.0f', cancelled),
    'cancelActionSignalled', string.format('%.0f', signalled))
return {'OK', string.format('%.0f', revision + 1), ARGV[4], ARGV[5], string.format('%.0f', nextCursor),
    string.format('%.0f', now), string.format('%.0f', actionWatch), string.format('%.0f', cancelled), string.format('%.0f', signalled), string.format('%.0f', now)}
