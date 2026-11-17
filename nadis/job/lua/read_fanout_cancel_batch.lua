-- 业务作用：在原完整取消保护内只读冻结固定cursor范围的路由与租约元数据，不读取业务参数或推进取消。
-- KEYS为root/watch及本批原序shard；ARGV为原取消十七参数、cursor/count/protocol/字节预算及逐片seq/executionKey。
-- 返回完整根控制和逐片PRESENT/ABSENT观察或单项封闭拒绝；ABSENT不证明从未发布或没有在途业务。
local maximum = 9007199254740991
local total, cursor, count = tonumber(ARGV[10]), tonumber(ARGV[18]), tonumber(ARGV[19])
local budget = tonumber(ARGV[21])
if not total or total < 0 or total > 1024 or total ~= math.floor(total)
        or not cursor or cursor < 0 or cursor > total or cursor ~= math.floor(cursor)
        or not count or count < 0 or count > total - cursor or count ~= math.floor(count)
        or #KEYS ~= 2 + count or #ARGV ~= 21 + count * 2
        or not budget or budget <= 0 or budget > 4194304 or budget ~= math.floor(budget) then
    return {'LIMIT'}
end
local rootType = redis.call('TYPE', KEYS[1]).ok
if rootType == 'none' then
    return {'NOT_FOUND'}
end
if rootType ~= 'hash' or redis.call('TYPE', KEYS[2]).ok ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
local failure
local used = 0

-- field 业务作用：在读取固定元数据前累计字节预算，损坏大字段不能扩张批次观察。
-- 参数说明：
-- - key：固定原根或当前范围的分片HASH。
-- - name：明确白名单字段，不包含正文。
-- - limit：该字段独立字节上限。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取超量内容或返回部分计划。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > budget - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：让根保护时刻、游标和声明计数只依赖明确持久化的规范共同整数。
-- 参数说明：
-- - name：原根必须存在的数字字段。
-- 返回：规范非负整数；缺失或歧义记录STORAGE_MISMATCH，不能补零形成观察。
local function number(name)
    local text = field(KEYS[1], name, 16)
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local names = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createDeadlineAt', 'schedulerQualifier'}
for index, name in ipairs(names) do
    if field(KEYS[1], name, string.len(ARGV[index])) ~= ARGV[index] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
-- 既有状态本身不能替代完整保护证据，旧半写或其它配置不能据此派生可误用的批次。
-- 普通观察保持完整取消保护域；专用最终采用组合必须另外核对原意图、事件和GC才可交付确认。
local allowCreatingFinalized = false
-- CREATING_FINALIZATION_STATE_POLICY
local rootState = field(KEYS[1], 'state', 32)
if rootState ~= 'CANCELLING' and not (allowCreatingFinalized and rootState == 'CANCELLED') then
    return {failure or 'NOT_CANCELLING'}
end
if field(KEYS[1], 'cancelIntentDigest', 64) ~= ARGV[17] or field(KEYS[1], 'cancelReason', 4096) ~= ARGV[16] then
    return {failure or 'INTENT_MISMATCH'}
end
local observedCursor = number('cancelCursor')
if failure then
    return {failure}
end
if observedCursor ~= cursor then
    return {'STALE'}
end
local protectedAt = number('cancelProtectedAt')
local nextWatchAt = number('nextWatchAt')
local created = number('createdShardCount')
local counts = {}
local terminal = 0
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    local value = number(name)
    if value > total - terminal then
        return {failure or 'STORAGE_MISMATCH'}
    end
    terminal = terminal + value
    counts[#counts + 1] = string.format('%.0f', value)
end
if failure then
    return {failure}
end
if created > total then
    return {'STORAGE_MISMATCH'}
end
local snapshot = field(KEYS[1], 'snapshotId', 32)
if not snapshot or string.len(snapshot) ~= 32 or not string.match(snapshot, '^[0-9a-f]+$') then
    return {failure or 'STORAGE_MISMATCH'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or protectedAt <= 0 or protectedAt > now then
    return {'CLOCK_MISMATCH'}
end
-- 读取不延长保护，当前watch和无物理过期约束仍须完整，不为缺席索引自动补账。
local expectedWatchAt = nextWatchAt
-- 专用对账组合只有完整结束材料成立时才选择后续watch；原批次历史与普通观察仍沿原值核对。
-- CANCELLATION_RECONCILIATION_WATCH_POLICY
if nextWatchAt < protectedAt or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= expectedWatchAt then
    return {'STORAGE_MISMATCH'}
end
if redis.call('PTTL', KEYS[1]) ~= -1 or redis.call('PTTL', KEYS[2]) ~= -1 then
    return {'RETENTION_LIMIT'}
end
local actionNames = {'cancelActionRevision', 'cancelActionPendingDigest', 'cancelActionCompletedDigest',
    'cancelActionStartedAt', 'cancelActionCompletedAt', 'cancelActionStart', 'cancelActionCount',
    'cancelActionNextCursor', 'cancelActionNextWatchAt', 'cancelActionCancelled', 'cancelActionSignalled'}
local action = {}
local present = 0
for index, name in ipairs(actionNames) do
    action[index] = field(KEYS[1], name, (index == 2 or index == 3) and 64 or 16) or false
    if action[index] then
        present = present + 1
    end
end
if failure then
    return {failure}
end
local actionObservation = {'0', '', '0', '0', '0', '0', '0', '0', '0', '0'}
if present ~= 0 then
    -- 不完整动作不能因游标再次相同而变成新一轮授权，读取也不能替部分副作用补完成材料。
    if present ~= #actionNames or string.len(action[2]) ~= 64 or not string.match(action[2], '^[0-9a-f]+$')
            or action[2] ~= action[3] then
        return {'STORAGE_MISMATCH'}
    end
    local values = {}
    for _, index in ipairs({1, 4, 5, 6, 7, 8, 9, 10, 11}) do
        local value = tonumber(action[index])
        if not value or value > maximum or (action[index] ~= '0' and not string.match(action[index], '^[1-9][0-9]*$')) then
            return {'STORAGE_MISMATCH'}
        end
        values[index] = value
    end
    local revision, started, completed = values[1], values[4], values[5]
    local first, size, nextCursor = values[6], values[7], values[8]
    local actionWatch, cancelled, signalled = values[9], values[10], values[11]
    if revision <= 0 or started < protectedAt or completed < started or completed > now
            or first > total or size > total - first or (size == 0 and first < total)
            or cancelled > size or signalled > size - cancelled
            or nextCursor ~= (first + size < total and first + size or 0)
            or actionWatch < completed or nextCursor ~= cursor or actionWatch ~= nextWatchAt then
        return {'STORAGE_MISMATCH'}
    end
    actionObservation = {action[1], action[3], action[4], action[5], action[6], action[7], action[8], action[9], action[10], action[11]}
end
local rowNames = {'seq', 'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision',
    'assignmentEpoch', 'assignmentCount', 'state', 'attempt', 'attemptToken', 'owner', 'leaseUntil',
    'inboxMessageId', 'originExecutorId', 'receiptRetryCount', 'readyWakeupCount',
    'cancelRequestedAt', 'finishedAt', 'resultCode'}
local rowLimits = {16, 512, 257, 128, 16, 16, 16, 32, 16, 16, 386, 16, 41, 386, 16, 16, 16, 16, 32}
local rows = {}
for index = 1, count do
    local key = KEYS[index + 2]
    local seq, execution = ARGV[22 + (index - 1) * 2], ARGV[23 + (index - 1) * 2]
    if tonumber(seq) ~= cursor + index - 1 then
        return {'IDENTITY_MISMATCH'}
    end
    local kind = redis.call('TYPE', key).ok
    if kind == 'none' then
        rows[#rows + 1] = {'ABSENT'}
    elseif kind ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    else
        -- 非空legacy stub没有自带归属和协议，不能仅凭键前缀把它升级为完整取消控制材料。
        if field(key, 'schedulerQualifier', 128) ~= ARGV[15] then
            return {failure or 'SOURCE_MISMATCH'}
        end
        if field(key, 'protocolVersion', 16) ~= ARGV[20] then
            return {failure or 'PROTOCOL_MISMATCH'}
        end
        local contract = {
            {'fanoutId', ARGV[1]},
            {'rootRunId', ARGV[2]},
            {'workerName', ARGV[6]},
            {'contractRevision', ARGV[7]},
            {'schemaId', ARGV[8]},
            {'wireCodec', ARGV[9]},
            {'shardTotal', ARGV[10]},
            {'snapshotId', snapshot},
            {'shardIndex', seq},
            {'seq', seq},
            {'executionKey', execution}
        }
        for _, item in ipairs(contract) do
            if field(key, item[1], string.len(item[2])) ~= item[2] then
                return {failure or 'IDENTITY_MISMATCH'}
            end
        end
        local row = {'PRESENT'}
        for offset, name in ipairs(rowNames) do
            row[#row + 1] = field(key, name, rowLimits[offset]) or false
        end
        if failure then
            return {failure}
        end
        rows[#rows + 1] = row
    end
end
return {'OK', string.format('%.0f', now), string.format('%.0f', protectedAt), snapshot,
    string.format('%.0f', nextWatchAt), string.format('%.0f', created),
    counts[1], counts[2], counts[3], counts[4], counts[5], rows, actionObservation}
