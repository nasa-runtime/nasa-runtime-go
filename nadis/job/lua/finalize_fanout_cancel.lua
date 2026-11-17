-- 业务作用：在完整取消保护及全量持久终态证据内发布最终事件和GC，最后将根收敛为CANCELLED。
-- KEYS为原共同七键及全量原序shard；ARGV为fid/reason/retention、原保护十七参数、protocol、JSON预算、完整Proof、最终摘要及完成流容量。
-- 返回完整最终确认、同原意图严格采用或单项拒绝；未完成意图不补写，最终持久终态不代表所有旧业务已经物理退出。
local maximum = 9007199254740991
local budget, retention, streamLimit = tonumber(ARGV[22]), tonumber(ARGV[3]), tonumber(ARGV[25])
if #ARGV ~= 25 or not budget or budget <= 0 or budget > 33554432 or string.len(ARGV[23]) > budget
        or not retention or retention <= 0 or retention > maximum or retention ~= math.floor(retention)
        or not streamLimit or streamLimit <= 0 or streamLimit > maximum or streamLimit ~= math.floor(streamLimit)
        or string.len(ARGV[24]) ~= 64 or not string.match(ARGV[24], '^[0-9a-f]+$') then
    return {'LIMIT'}
end
local decoded, proof = pcall(cjson.decode, ARGV[23])
if not decoded or type(proof) ~= 'table' or type(proof.Batch) ~= 'table' or type(proof.Keys) ~= 'table' then
    return {'LIMIT'}
end
local expected = proof.Batch
local total = tonumber(ARGV[13])
if not total or total < 0 or total > 1024 or total ~= math.floor(total) or #KEYS ~= 7 + total
        or type(expected.Root) ~= 'table' or type(expected.Action) ~= 'table'
        or type(expected.Shards) ~= 'table' or #expected.Shards ~= total
        or type(expected.Keys) ~= 'table' or #expected.Keys ~= 7 + total * 2
        or type(expected.Arguments) ~= 'table' or #expected.Arguments ~= 7
        or #proof.Keys ~= 5 + total or expected.Start ~= 0 or expected.Count ~= total
        or expected.Root.ShardTotal ~= total or expected.Root.CancelCursor ~= 0
        or ARGV[1] ~= ARGV[4] or ARGV[2] ~= ARGV[19] or expected.Arguments[3] ~= ARGV[3] then
    return {'LIMIT'}
end
for index = 1, 7 do
    if KEYS[index] ~= expected.Keys[index] then
        return {'IDENTITY_MISMATCH'}
    end
end
for index = 1, total do
    if KEYS[7 + index] ~= proof.Keys[5 + index] or KEYS[7 + index] ~= expected.Keys[6 + index * 2] then
        return {'IDENTITY_MISMATCH'}
    end
end
local rootType = redis.call('TYPE', KEYS[1]).ok
if rootType == 'none' then
    return {'NOT_FOUND'}
end
-- 所有发布及读取坐标先核对类型和证据寿命，事件或GC尾部损坏不能在根终态后才暴露。
for index, key in ipairs(KEYS) do
    local kind = redis.call('TYPE', key).ok
    local valid = index == 1 and kind == 'hash'
        or index == 2 and kind == 'zset'
        or index == 3 and (kind == 'none' or kind == 'stream')
        or index >= 4 and index <= 7 and (kind == 'none' or kind == 'zset')
        or index >= 8 and kind == 'hash'
    if not valid then
        if index >= 8 and kind == 'none' then
            return {'INCOMPLETE'}
        end
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', key) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local failure
local used = 0

-- field 业务作用：对固定控制字段先限字节再读取，终态证明不能被正文或损坏大字段扩大。
-- 参数说明：
-- - key：已确认类型的原控制HASH。
-- - name：明确白名单字段。
-- - limit：当前字段独立字节上限。
-- 返回：原文本或缺席nil；超字段或累计4MiB预算记录LIMIT，首写前拒绝。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：限定根时刻、修订及计数的共同精确整数，不能以缺席或歧义文本制造完成条件。
-- 参数说明：
-- - name：固定根整数名。
-- - optional：仅显式允许初始缺席的字段可解释为零。
-- 返回：规范非负整数；非法记录STORAGE_MISMATCH，不写入。
local function integer(name, optional)
    local text = field(KEYS[1], name, 16)
    if optional and not text then
        return 0
    end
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
    if field(KEYS[1], name, string.len(ARGV[index + 3])) ~= ARGV[index + 3] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
local state = field(KEYS[1], 'state', 32)
if state ~= 'CANCELLING' and state ~= 'CANCELLED' then
    return {failure or 'STATE_MISMATCH'}
end
local adopted = state == 'CANCELLED'
if field(KEYS[1], 'cancelReason', 4096) ~= ARGV[19] or field(KEYS[1], 'cancelIntentDigest', 64) ~= ARGV[20] then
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
local expectedReconciledAt, expectedWatchScore = 0, expected.NextWatchAt
-- 专用对账采用先完整核对结束材料，才允许后续reconciled及watch；原最终化始终保持原阶段门禁。
-- PHYSICAL_CANCEL_RECONCILIATION_POLICY
if integer('cancelProtectedAt', false) ~= expected.ProtectedAt or expected.ProtectedAt <= 0 or expected.ProtectedAt > now
        or integer('cancelCursor', false) ~= 0 or integer('nextWatchAt', false) ~= expected.NextWatchAt
        or integer('createdShardCount', false) ~= expected.CreatedShardCount
        or integer('cleanupCursor', true) ~= 0 or integer('reconciledAt', true) ~= expectedReconciledAt
        or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= expectedWatchScore then
    return {failure or 'STALE'}
end
local actionNames = {'cancelActionRevision', 'cancelActionPendingDigest', 'cancelActionCompletedDigest',
    'cancelActionStartedAt', 'cancelActionCompletedAt', 'cancelActionStart', 'cancelActionCount',
    'cancelActionNextCursor', 'cancelActionNextWatchAt', 'cancelActionCancelled', 'cancelActionSignalled'}
local actionValues = {expected.Action.Revision, expected.Action.IntentDigest, expected.Action.IntentDigest,
    expected.Action.StartedAt, expected.Action.CompletedAt, expected.Action.Start, expected.Action.Count,
    expected.Action.NextCursor, expected.Action.NextWatchAt, expected.Action.Cancelled, expected.Action.Signalled}
for index, name in ipairs(actionNames) do
    local raw = field(KEYS[1], name, (index == 2 or index == 3) and 64 or 16)
    if expected.Action.Revision == 0 then
        if raw then
            return {failure or 'STORAGE_MISMATCH'}
        end
    elseif index == 2 or index == 3 then
        if raw ~= actionValues[index] then
            return {failure or 'STALE'}
        end
    elseif raw ~= string.format('%.0f', actionValues[index]) then
        return {failure or 'STALE'}
    end
end
local finalNames = {'cancelFinalizationIntentDigest', 'cancelFinalizationStartedAt',
    'cancelFinalizationCompletedDigest', 'cancelFinalizationCompletedAt', 'cancelFinalizationEventId'}
local final = {}
local present = 0
for index, name in ipairs(finalNames) do
    final[index] = field(KEYS[1], name, (index == 1 or index == 3) and 64 or (index == 5 and 41 or 16)) or false
    if final[index] then
        present = present + 1
    end
end
if failure then
    return {failure}
end
local finishedAt, expireAt, eventId = now, 0, ''
if adopted then
    -- 根状态不能单独证明本次请求完成，只有同原完整意图及固定时刻/事件才进入全后置采用检查。
    if present ~= #finalNames or final[1] ~= ARGV[24] or final[3] ~= ARGV[24] then
        return {'INTENT_MISMATCH'}
    end
    finishedAt = integer('cancelFinalizationStartedAt', false)
    if finishedAt <= 0 or integer('cancelFinalizationCompletedAt', false) ~= finishedAt
            or integer('finishedAt', false) ~= finishedAt or finishedAt < expected.RedisNow or finishedAt > now then
        return {failure or 'CLOCK_MISMATCH'}
    end
    eventId = final[5]
else
    -- 未完成最终意图不能由新读取得另一份请求接管，也不允许已存在保留期限被重新计时。
    if present ~= 0 or integer('finishedAt', true) ~= 0 or integer('expireAt', true) ~= 0 then
        return {failure or 'STORAGE_MISMATCH'}
    end
end
if finishedAt > maximum - retention then
    return {'LIMIT'}
end
expireAt = finishedAt + retention
if adopted and integer('expireAt', false) ~= expireAt then
    return {failure or 'STORAGE_MISMATCH'}
end
local categories = {
    SUCCEEDED = 1,
    FAILED = 2,
    DEAD = 3,
    SKIPPED = 4,
    CANCELLED = 5
}
local counts = {0, 0, 0, 0, 0}
local rowNames = {'seq', 'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision',
    'assignmentEpoch', 'assignmentCount', 'state', 'attempt', 'attemptToken', 'owner', 'leaseUntil',
    'inboxMessageId', 'originExecutorId', 'receiptRetryCount', 'readyWakeupCount', 'cancelRequestedAt', 'finishedAt', 'resultCode'}
local properties = {'Seq', 'ExecutionKey', 'TargetNodeIdentity', 'TargetStartupID', 'TargetHeartbeatRevision',
    'AssignmentEpoch', 'AssignmentCount', 'State', 'Attempt', 'AttemptToken', 'Owner', 'LeaseUntil',
    'InboxMessageID', 'OriginExecutorID', 'ReceiptRetryCount', 'ReadyWakeupCount', 'CancelRequestedAt', 'FinishedAt', 'ResultCode'}
local limits = {16, 512, 257, 128, 16, 16, 16, 32, 16, 16, 386, 16, 41, 386, 16, 16, 16, 16, 32}
for index, row in ipairs(expected.Shards) do
    if row.Exists ~= true then
        return {'INCOMPLETE'}
    end
    local key = KEYS[7 + index]
    if row.Seq ~= index - 1 or row.Owner ~= '' or row.LeaseUntil ~= 0 or row.FinishedAt <= 0 or row.FinishedAt > now or not categories[row.State] then
        return {'STORAGE_MISMATCH'}
    end
    if field(key, 'schedulerQualifier', 128) ~= ARGV[18] then
        return {failure or 'SOURCE_MISMATCH'}
    end
    if field(key, 'protocolVersion', 16) ~= ARGV[21] then
        return {failure or 'PROTOCOL_MISMATCH'}
    end
    for _, item in ipairs({{'fanoutId', ARGV[4]}, {'rootRunId', ARGV[5]}, {'workerName', ARGV[9]},
            {'contractRevision', ARGV[10]}, {'schemaId', ARGV[11]}, {'wireCodec', ARGV[12]},
            {'shardTotal', ARGV[13]}, {'snapshotId', expected.SnapshotID}, {'shardIndex', string.format('%.0f', row.Seq)}}) do
        if field(key, item[1], string.len(item[2])) ~= item[2] then
            return {failure or 'IDENTITY_MISMATCH'}
        end
    end
    for offset, name in ipairs(rowNames) do
        local raw = field(key, name, limits[offset])
        local value = row[properties[offset]]
        local mismatch
        if type(value) == 'number' then
            mismatch = raw ~= string.format('%.0f', value) and not (value == 0 and not raw)
        else
            mismatch = (raw or '') ~= (value or '')
        end
        if mismatch then
            return {failure or (offset <= 2 and 'IDENTITY_MISMATCH' or 'STALE')}
        end
    end
    local member = ARGV[1] .. ':' .. string.format('%.0f', row.Seq)
    for position = 5, 7 do
        if redis.call('ZSCORE', KEYS[position], member) then
            return {'INDEX_MISMATCH'}
        end
    end
    counts[categories[row.State]] = counts[categories[row.State]] + 1
end
local expectedCounts = {expected.SuccessCount, expected.FailedCount, expected.DeadCount, expected.SkippedCount, expected.CancelledCount}
for index, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if integer(name, false) ~= counts[index] or counts[index] ~= expectedCounts[index] then
        return {failure or 'COUNT_MISMATCH'}
    end
end
if failure then
    return {failure}
end
if adopted then
    local left, right = string.match(eventId, '^([0-9]+)%-([0-9]+)$')
    local upper = '18446744073709551615'
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or string.len(part) > 20 or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or (string.len(part) == 20 and part > upper) then
            return {'STORAGE_MISMATCH'}
        end
    end
    if eventId == '0-0' or redis.call('TYPE', KEYS[3]).ok ~= 'stream'
            or tonumber(redis.call('ZSCORE', KEYS[4], ARGV[1])) ~= expireAt then
        return {'STORAGE_MISMATCH'}
    end
    local entries = redis.call('XRANGE', KEYS[3], eventId, eventId, 'COUNT', 1)
    local fields = {'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[5],
        'state', 'CANCELLED', 'cancelReason', ARGV[2], 'cancelFinalizationIntentDigest', ARGV[24],
        'cancelledCount', string.format('%.0f', counts[5])}
    if #entries ~= 1 or entries[1][1] ~= eventId or #entries[1][2] ~= #fields then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(fields) do
        if entries[1][2][index] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    return {'ADOPTED', 'CANCELLED', ARGV[13], string.format('%.0f', expected.Action.Revision),
        string.format('%.0f', finishedAt), string.format('%.0f', expireAt), eventId, string.format('%.0f', now)}
end
local nowText, expireText = string.format('%.0f', now), string.format('%.0f', expireAt)
-- 最终意图先于所有外部发布，后部异常仍保持CANCELLING，不能由重复请求生成第二份事件或延长期限。
redis.call('HSET', KEYS[1], 'cancelFinalizationIntentDigest', ARGV[24], 'cancelFinalizationStartedAt', nowText)
eventId = redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[25], '*',
    'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[5],
    'state', 'CANCELLED', 'cancelReason', ARGV[2], 'cancelFinalizationIntentDigest', ARGV[24],
    'cancelledCount', string.format('%.0f', counts[5]))
redis.call('ZADD', KEYS[4], expireText, ARGV[1])
-- 事件只唤醒且GC不能提前回收；完整证据与最终状态最后同次发布，普通根回填仍须独立证明。
redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', nowText, 'expireAt', expireText,
    'cancelFinalizationIntentDigest', ARGV[24], 'cancelFinalizationStartedAt', nowText,
    'cancelFinalizationCompletedDigest', ARGV[24], 'cancelFinalizationCompletedAt', nowText,
    'cancelFinalizationEventId', eventId)
return {'OK', 'CANCELLED', ARGV[13], string.format('%.0f', expected.Action.Revision), nowText, expireText, eventId, nowText}
