-- 业务作用：复验整桶缺席的原完整取消屏障及真实确认历史，先发布事件与GC、最后收敛独立取消终态。
-- KEYS为root/watch/completion/GC/receipts/ready/leases及全部原序Shard；ARGV为原22项屏障参数、最终意图、保留期、原保护时刻、原观察时刻、完成流容量及协议。
-- 返回完整OK或ADOPTED；不重建屏障、不生成物理片、不完成普通根、不清除未知或标记对账。
local maximum = 9007199254740991

-- integer 业务作用：限定原时刻、容量及计数为共同精确整数，禁止歧义文本改变最终发布边界。
-- 参数说明：
-- - text：原控制参数或固定HASH字段。
-- - positive：是否必须严格大于零。
-- 返回：规范精确整数；缺席、超限或歧义返回nil，调用方不得继续写入。
local function integer(text, positive)
    if type(text) ~= 'string' or string.len(text) > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (positive and value <= 0) then
        return nil
    end
    return value
end

local total = integer(ARGV[10], true)
local retention, protected, observed = integer(ARGV[24], true), integer(ARGV[25], true), integer(ARGV[26], true)
local capacity, protocol = integer(ARGV[27], true), integer(ARGV[28], true)
if #ARGV ~= 28 or not total or total > 1024 or #KEYS ~= 7 + total
        or not retention or not protected or not observed or observed < protected or not capacity or not protocol
        or string.len(ARGV[5]) > 4194304 or string.len(ARGV[21]) < 1 or string.len(ARGV[21]) > 4096
        or string.len(ARGV[23]) ~= 64 or not string.match(ARGV[23], '^[0-9a-f]+$') then
    return {'LIMIT'}
end
local rootType = redis.call('TYPE', KEYS[1]).ok
if rootType == 'none' then
    return {'NOT_FOUND'}
end
-- 完成流、共享索引及根必须先通过类型和永久保留门禁，不能在最终状态发布后才发现证据不可保存。
for index = 1, 7 do
    local kind = redis.call('TYPE', KEYS[index]).ok
    local valid = index == 1 and kind == 'hash'
        or index == 2 and kind == 'zset'
        or index == 3 and (kind == 'none' or kind == 'stream')
        or index >= 4 and (kind == 'none' or kind == 'zset')
    if not valid then
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
-- 真实屏障确认的观察只允许自然推进，不能用完整但更早的桶观察替换已知历史。
if now <= 0 or now > maximum or now < observed then
    return {'CLOCK_MISMATCH'}
end
for index = 1, total do
    if redis.call('TYPE', KEYS[7 + index]).ok ~= 'none' then
        return {'INCOMPLETE'}
    end
    local member = ARGV[1] .. ':' .. string.format('%.0f', index - 1)
    for position = 5, 7 do
        if redis.call('ZSCORE', KEYS[position], member) then
            return {'INDEX_MISMATCH'}
        end
    end
end
local used, failure = 0, nil

-- field 业务作用：仅按原合同及累计4MiB控制预算读取屏障，异常快照或附加字段不能扩张复验工作。
-- 参数说明：
-- - name：固定合同、保护或最终字段。
-- - limit：本字段允许读取的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，禁止随后写入。
local function field(name, limit)
    local size = redis.call('HSTRLEN', KEYS[1], name)
    if size > limit or size > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + size
    return redis.call('HGET', KEYS[1], name) or nil
end

local state = field('state', 32)
if failure then
    return {failure}
end
if state ~= 'CANCELLING' and state ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end
local adopted = state == 'CANCELLED'
local contract = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
local expected = {
    protocolVersion = ARGV[28],
    beginIntentDigest = ARGV[18],
    rootPrepareIntentDigest = ARGV[20],
    state = state,
    createDeadlineAt = ARGV[19],
    createdShardCount = '0',
    deliveryCursor = '0',
    successCount = '0',
    failedCount = '0',
    deadCount = '0',
    skippedCount = '0',
    cancelledCount = '0',
    cancelCursor = '0',
    cancelReason = ARGV[21],
    cancelIntentDigest = ARGV[22],
    absentCreationCancelIntentDigest = ARGV[22],
}
for index, name in ipairs(contract) do
    expected[name] = ARGV[index]
end
local count = 0
for name, value in pairs(expected) do
    count = count + 1
    local actual = field(name, string.len(value))
    if failure then
        return {failure}
    end
    if actual ~= value then
        if name == 'schedulerQualifier' then
            return {'SOURCE_MISMATCH'}
        end
        if name == 'protocolVersion' then
            return {'PROTOCOL_MISMATCH'}
        end
        return {'INTENT_MISMATCH'}
    end
end
for _, name in ipairs({'createdAt', 'cancelProtectedAt', 'nextWatchAt', 'absentCreationCancelCompletedAt'}) do
    if field(name, 16) ~= ARGV[25] then
        return {failure or 'STALE'}
    end
end
if field('absentCreationCancelCompletedDigest', 64) ~= ARGV[22] then
    return {failure or 'INTENT_MISMATCH'}
end
if tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= protected then
    return {'INDEX_MISMATCH'}
end
local names = {'cancelFinalizationKind', 'cancelFinalizationIntentDigest', 'cancelFinalizationStartedAt',
    'cancelFinalizationCompletedDigest', 'cancelFinalizationCompletedAt', 'cancelFinalizationEventId', 'finishedAt', 'expireAt',
    'absentCreationCancelledCount'}
local final, present = {}, 0
for index, name in ipairs(names) do
    final[index] = field(name, index == 1 and 32 or (index == 2 or index == 4) and 64 or index == 6 and 41 or 16)
    if final[index] then
        present = present + 1
    end
end
if failure then
    return {failure}
end
local finished, expire, event = now, 0, ''
if adopted then
    -- 桶终态须保留同原最终意图及全部固定完成字段，不能用另一最终动作或半发布接管原责任。
    if present ~= #names or final[1] ~= 'ABSENT_CREATION' or final[2] ~= ARGV[23] or final[4] ~= ARGV[23] or final[9] ~= ARGV[10]
            or redis.call('HLEN', KEYS[1]) ~= count + 5 + #names then
        return {'INTENT_MISMATCH'}
    end
    finished = integer(final[3], true)
    if not finished or final[5] ~= final[3] or final[7] ~= final[3] or finished < observed or finished > now then
        return {'CLOCK_MISMATCH'}
    end
    event = final[6]
else
    -- 任何已有最终意图或孤立GC均保留未完成责任，新请求不能补齐旧事件、到期或结束标记。
    if present ~= 0 or redis.call('HLEN', KEYS[1]) ~= count + 5 then
        return {'INTENT_MISMATCH'}
    end
    if redis.call('ZSCORE', KEYS[4], ARGV[1]) then
        return {'STORAGE_MISMATCH'}
    end
end
if finished > maximum - retention then
    return {'LIMIT'}
end
expire = finished + retention
local eventFields = {'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[2],
    'state', 'CANCELLED', 'cancelReason', ARGV[21], 'cancelFinalizationIntentDigest', ARGV[23],
    'cancelFinalizationKind', 'ABSENT_CREATION', 'cancelledCount', '0',
    'absentRegisteredCount', ARGV[10], 'absentCreationCancelIntentDigest', ARGV[22]}
if adopted then
    local left, right = string.match(event, '^([0-9]+)%-([0-9]+)$')
    local upper = '18446744073709551615'
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or string.len(part) > 20 or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or (string.len(part) == 20 and part > upper) then
            return {'STORAGE_MISMATCH'}
        end
    end
    if event == '0-0' or final[8] ~= string.format('%.0f', expire)
            or tonumber(redis.call('ZSCORE', KEYS[4], ARGV[1])) ~= expire
            or redis.call('TYPE', KEYS[3]).ok ~= 'stream' then
        return {'STORAGE_MISMATCH'}
    end
    local entries = redis.call('XRANGE', KEYS[3], event, event, 'COUNT', 1)
    if #entries ~= 1 or entries[1][1] ~= event or #entries[1][2] ~= #eventFields then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(eventFields) do
        if entries[1][2][index] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    return {'ADOPTED', 'CANCELLED', ARGV[10], ARGV[10], ARGV[25], string.format('%.0f', finished),
        string.format('%.0f', expire), event, string.format('%.0f', now)}
end
local nowText, expireText = string.format('%.0f', now), string.format('%.0f', expire)
-- 最终意图先于外部发布，后部异常继续保留CANCELLING及原屏障，禁止自动补写或重发。
redis.call('HSET', KEYS[1], 'cancelFinalizationKind', 'ABSENT_CREATION',
    'cancelFinalizationIntentDigest', ARGV[23], 'cancelFinalizationStartedAt', nowText)
event = redis.call('XADD', KEYS[3], 'MAXLEN', '~', ARGV[27], '*', unpack(eventFields))
redis.call('ZADD', KEYS[4], expireText, ARGV[1])
-- 事件及固定GC先保存，完整CANCELLED最后发布；普通根完成、对账和未知责任仍有独立门禁。
redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', nowText, 'expireAt', expireText,
    'cancelFinalizationKind', 'ABSENT_CREATION', 'cancelFinalizationIntentDigest', ARGV[23],
    'cancelFinalizationStartedAt', nowText, 'cancelFinalizationCompletedDigest', ARGV[23],
    'cancelFinalizationCompletedAt', nowText, 'cancelFinalizationEventId', event, 'absentCreationCancelledCount', ARGV[10])
return {'OK', 'CANCELLED', ARGV[10], ARGV[10], ARGV[25], nowText, expireText, event, nowText}
