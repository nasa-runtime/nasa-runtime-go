-- 业务作用：复验完整冻结计划及全部初始分片，在事件和watch发布后最后开放COMMITTED，保留任何未完成提交证据。
-- KEYS前三项为原root、roots/watch、completion，随后是全部原序分片；ARGV保原fanoutId并附可信意图、预算、Begin合同、各批证据及全量十五字段。
-- 返回OK或ADOPTED、当前时刻、原提交时刻及事件ID，或固定拒绝；确定拒绝不改状态，发送后异常不能解释为回滚。
local maximum = 9007199254740991
local total, batchSize, batchCount = tonumber(ARGV[7]), tonumber(ARGV[8]), tonumber(ARGV[9])
if not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or not batchSize or batchSize <= 0 or batchSize > 2147483647 or batchSize ~= math.floor(batchSize)
        or not batchCount or batchCount ~= math.floor((total - 1) / batchSize) + 1
        or #KEYS ~= total + 3 or #ARGV ~= 30 + batchCount + total * 15 then
    return {'LIMIT'}
end
local deadline, payloadBytes = tonumber(ARGV[6]), tonumber(ARGV[10])
local singleLimit, totalLimit = tonumber(ARGV[11]), tonumber(ARGV[12])
if not singleLimit or singleLimit < 0 or not totalLimit or totalLimit < singleLimit
        or not payloadBytes or payloadBytes < 0 or payloadBytes > totalLimit
        or ARGV[1] ~= ARGV[14] or total ~= tonumber(ARGV[23]) then
    return {'LIMIT'}
end
-- 先检查全部发布与读取坐标类型，后部索引或分片损坏不能发生在提交保护证据写入之后。
for index = 1, #KEYS do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        if kind == 'none' then
            return {'STATE_MISMATCH'}
        end
        if kind ~= 'hash' then
            return {'STORAGE_MISMATCH'}
        end
    elseif index == 2 then
        if kind ~= 'zset' then
            return {'STORAGE_MISMATCH'}
        end
    elseif index == 3 then
        if kind ~= 'none' and kind ~= 'stream' then
            return {'STORAGE_MISMATCH'}
        end
    elseif kind == 'none' then
        return {'INCOMPLETE'}
    elseif kind ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
end
local failure

-- field 业务作用：按冻结合同的字段预算读取既有HASH，损坏大字段不能放大提交复验工作。
-- 参数说明：
-- - key：已经检查类型的固定HASH。
-- - name：允许读取的固定控制或有界批次字段名。
-- - limit：该字段的最大合法字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT并阻止后续写入。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：只采用规范的共同非负精确整数，缺失或歧义计数不能成为完整计划证明。
-- 参数说明：
-- - key：已检查类型的HASH。
-- - name：必须存在的固定整数名。
-- 返回：合法整数；异常记录STORAGE_MISMATCH，不以零补齐缺失证据。
local function number(key, name)
    local text = field(key, name, 16)
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or not deadline or deadline <= 0 or deadline > maximum
        or deadline - now > tonumber(ARGV[27]) then
    return {'CLOCK_MISMATCH'}
end
-- 即使根计数已经齐全，也只能沿普通根最初确认的创建截止提交，不能重新计时或借旧ACK越过窗口。
if now >= deadline then
    return {'DEADLINE_EXPIRED'}
end
local root = KEYS[1]
local state = field(root, 'state', 32)
if state ~= 'CREATING' and state ~= 'COMMITTED' then
    return {failure or 'STATE_MISMATCH'}
end
if field(root, 'beginIntentDigest', 64) ~= ARGV[4] or field(root, 'rootPrepareIntentDigest', 64) ~= ARGV[5] then
    return {failure or 'INTENT_MISMATCH'}
end
local rootFields = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
for index, name in ipairs(rootFields) do
    local expected = ARGV[13 + index]
    if field(root, name, string.len(expected)) ~= expected then
        return {failure or 'CONFLICT'}
    end
end
if field(root, 'shardPlanDigest', 64) ~= ARGV[3] or field(root, 'shardPlanBatchSize', 10) ~= ARGV[8]
        or field(root, 'shardPlanBatchCount', 4) ~= ARGV[9] or field(root, 'shardPlanPayloadBytes', 10) ~= ARGV[10] then
    return {failure or 'PLAN_MISMATCH'}
end
local createdAt = number(root, 'createdAt')
local storedDeadline = number(root, 'createDeadlineAt')
local createdCount = number(root, 'createdShardCount')
local nextWatch = number(root, 'nextWatchAt')
if number(root, 'deliveryCursor') ~= 0 then
    failure = failure or 'STATE_MISMATCH'
end
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if number(root, name) ~= 0 then
        failure = failure or 'STATE_MISMATCH'
    end
end
if failure then
    return {failure}
end
if createdAt <= 0 or createdAt > now or storedDeadline ~= deadline then
    return {'STORAGE_MISMATCH'}
end
if createdCount ~= total then
    return {'INCOMPLETE'}
end
-- 每个固定批次都必须有同一原计划的完整证据，不能用总数相等掩盖缺批或其它计划的计数。
for index = 0, batchCount - 1 do
    if field(root, 'shardBatch:' .. tostring(index), 64) ~= ARGV[31 + index] then
        return {failure or 'INCOMPLETE'}
    end
end
local intent = field(root, 'commitIntentDigest', 64)
local prepared = field(root, 'commitPreparedAt', 16)
local eventId = field(root, 'commitEventId', 41)
local committed = field(root, 'committedAt', 16)
if failure then
    return {failure}
end
local watch = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
local committedAt
if state == 'CREATING' then
    -- 提交保护证据或外部事件已部分发布时保留未决，不通过重复调用补事件、索引或最后提交状态。
    if intent or prepared or eventId or committed or nextWatch ~= deadline or watch ~= deadline then
        return {'STORAGE_MISMATCH'}
    end
else
    if intent ~= ARGV[2] then
        return {'INTENT_MISMATCH'}
    end
    committedAt = number(root, 'committedAt')
    -- 同一根的合法看门点可晚于提交；采用仍须锁定原提交时刻及事件，不能用检查时刻替代提交证据。
    if number(root, 'commitPreparedAt') ~= committedAt or committedAt < createdAt or committedAt > now
            or committedAt <= 0 or committedAt >= deadline or nextWatch < committedAt or watch ~= nextWatch or not eventId then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if failure then
        return {failure}
    end
end
-- 发布所需记录与索引的有限TTL都须覆盖原剩余窗口，不在提交时悄悄续期。
for _, index in ipairs({1, 2, 3}) do
    local ttl = redis.call('PTTL', KEYS[index])
    if ttl ~= -1 and ttl ~= -2 and ttl <= deadline - now then
        return {'RETENTION_LIMIT'}
    end
end
local shardFields = {'shardIndex', 'fanoutId', 'rootRunId', 'workerName', 'contractRevision',
    'schemaId', 'wireCodec', 'shardTotal', 'seq', 'executionKey', 'targetNodeIdentity',
    'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId', 'parameterPayload'}
local bytes = 0
for index = 0, total - 1 do
    local key, cursor = KEYS[index + 4], 31 + batchCount + index * 15
    local batch = math.floor(index / batchSize)
    -- 这里只接受完整初始分片，额外执行或取消字段不能被AWAITING_RECEIPT表面状态掩盖。
    if redis.call('HLEN', key) ~= 26 then
        return {'STORAGE_MISMATCH'}
    end
    for fieldIndex, name in ipairs(shardFields) do
        local expected = ARGV[cursor + fieldIndex - 1]
        if field(key, name, string.len(expected)) ~= expected then
            return {failure or 'CONFLICT'}
        end
    end
    if ARGV[cursor] ~= tostring(index) or ARGV[cursor + 8] ~= ARGV[cursor]
            or ARGV[cursor + 1] ~= ARGV[1] or ARGV[cursor + 2] ~= ARGV[15]
            or ARGV[cursor + 3] ~= ARGV[19] or ARGV[cursor + 4] ~= ARGV[20]
            or ARGV[cursor + 5] ~= ARGV[21] or ARGV[cursor + 6] ~= ARGV[22]
            or tonumber(ARGV[cursor + 7]) ~= total then
        return {'IDENTITY_MISMATCH'}
    end
    if field(key, 'snapshotId', 32) ~= ARGV[17] or field(key, 'schedulerQualifier', 128) ~= ARGV[30]
            or field(key, 'protocolVersion', 16) ~= ARGV[13]
            or field(key, 'shardPlanDigest', 64) ~= ARGV[3]
            or field(key, 'shardBatchDigest', 64) ~= ARGV[31 + batch]
            or field(key, 'state', 32) ~= 'AWAITING_RECEIPT' then
        return {failure or 'CONFLICT'}
    end
    for name, expected in pairs({attempt = 0, assignmentEpoch = 0, assignmentCount = 1,
            receiptRetryCount = 0, readyWakeupCount = 0}) do
        if number(key, name) ~= expected then
            return {failure or 'STATE_MISMATCH'}
        end
    end
    if failure then
        return {failure}
    end
    local payload = ARGV[cursor + 14]
    local length = string.len(payload)
    local padding = string.sub(payload, -2) == '==' and 2 or (string.sub(payload, -1) == '=' and 1 or 0)
    local size = length / 4 * 3 - padding
    if length % 4 ~= 0 or size < 0 or size > singleLimit then
        return {'LIMIT'}
    end
    bytes = bytes + size
    if bytes > payloadBytes then
        return {'LIMIT'}
    end
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl <= deadline - now then
        return {'RETENTION_LIMIT'}
    end
end
if bytes ~= payloadBytes then
    return {'LIMIT'}
end
if state == 'COMMITTED' then
    -- 采用必须沿原事件ID核对同一意图，事件丢失或被替换不能只凭COMMITTED清除未完成发布。
    local left, right = string.match(eventId, '^([0-9]+)%-([0-9]+)$')
    local upper = '18446744073709551615'
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or string.len(part) > 20 or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or (string.len(part) == 20 and part > upper) then
            return {'STORAGE_MISMATCH'}
        end
    end
    if eventId == '0-0' then
        return {'STORAGE_MISMATCH'}
    end
    local entries = redis.call('XRANGE', KEYS[3], eventId, eventId, 'COUNT', 1)
    local expected = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[15],
        'commitIntentDigest', ARGV[2], 'shardPlanDigest', ARGV[3]}
    if #entries ~= 1 or entries[1][1] ~= eventId or #entries[1][2] ~= #expected then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(expected) do
        if entries[1][2][index] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    return {'ADOPTED', string.format('%.0f', now), string.format('%.0f', committedAt), eventId}
end
local nowText = string.format('%.0f', now)
-- 先保存不可自动补偿的提交意图，后部失败仍保持CREATING并留下明确未完成证据，不能重放生成第二份事件。
redis.call('HSET', root, 'commitIntentDigest', ARGV[2], 'commitPreparedAt', nowText)
eventId = redis.call('XADD', KEYS[3], 'MAXLEN', '~', 100000, '*',
    'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[15],
    'commitIntentDigest', ARGV[2], 'shardPlanDigest', ARGV[3])
redis.call('ZADD', KEYS[2], nowText, ARGV[1])
-- COMMITTED只在所需事件和watch均已发布后最后开放；消费者仍须复验根状态、原意图及事件身份，孤立事件不构成执行许可。
redis.call('HSET', root, 'state', 'COMMITTED', 'committedAt', nowText,
    'deliveryCursor', '0', 'nextWatchAt', nowText, 'commitEventId', eventId)
return {'OK', nowText, nowText, eventId}
