-- 业务作用：只读复验普通根等待转换所依据的完整桶提交证据、原分配初态与整个剩余等待的保留窗口。
-- KEYS为原root/watch/completion及全部原序分片；ARGV为冻结提交与创建合同、单片预算和逐片原分配。
-- 返回OK及当前时刻/固定等待截止，或封闭桶拒绝；不重放提交，不修改索引，不授予投递或业务执行权。
local maximum = 9007199254740991
local total, batchSize, batchCount = tonumber(ARGV[12]), tonumber(ARGV[10]), tonumber(ARGV[11])
if not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or not batchSize or batchSize <= 0 or batchSize > 2147483647 or batchSize ~= math.floor(batchSize)
        or batchCount ~= math.floor((total - 1) / batchSize) + 1
        or #KEYS ~= total + 3 or #ARGV ~= 32 + total * 6 then
    return {'LIMIT'}
end
-- 全部坐标先核对类型，缺失或损坏记录不能凭历史提交回执被当作当前保留证明。
for index = 1, #KEYS do
    local actual = redis.call('TYPE', KEYS[index]).ok
    local expected = index == 2 and 'zset' or (index == 3 and 'stream' or 'hash')
    if actual == 'none' then
        return {'INCOMPLETE'}
    end
    if actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
end
local failure

-- field 业务作用：限制桶控制与原分配字段的读取字节数，损坏大字段不能放大证明工作。
-- 参数说明：
-- - key：已核对类型的固定HASH。
-- - name：冻结合同、控制字段或有界批次证据。
-- - limit：允许读取的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取正文。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：只让规范共同整数进入提交证据证明，缺失或歧义数字不能被补为有效控制值。
-- 参数说明：
-- - key：已经检查类型的HASH。
-- - name：必须存在的固定非负数字。
-- 返回：合法整数；异常记录STORAGE_MISMATCH，不修改既有材料。
local function number(key, name)
    local text = field(key, name, 16)
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local committedAt, createDeadline, waitDeadline = tonumber(ARGV[6]), tonumber(ARGV[8]), tonumber(ARGV[9])
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or not committedAt or committedAt <= 0 or committedAt > now
        or not createDeadline or committedAt >= createDeadline or createDeadline > maximum
        or not waitDeadline or waitDeadline <= committedAt or waitDeadline > maximum then
    return {'CLOCK_MISMATCH'}
end
-- 创建截止只限制原提交时刻，等待沿原提交锚定的固定截止；晚到转换不能重新取得一整段等待期。
if now >= waitDeadline then
    return {'DEADLINE_EXPIRED'}
end
local root = KEYS[1]
if field(root, 'state', 32) ~= 'COMMITTED' then
    return {failure or 'STATE_MISMATCH'}
end
if field(root, 'commitIntentDigest', 64) ~= ARGV[2] or field(root, 'beginIntentDigest', 64) ~= ARGV[4]
        or field(root, 'rootPrepareIntentDigest', 64) ~= ARGV[5] then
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
if ARGV[1] ~= ARGV[14] or total ~= tonumber(ARGV[23]) then
    return {'IDENTITY_MISMATCH'}
end
if field(root, 'shardPlanDigest', 64) ~= ARGV[3] or field(root, 'shardPlanBatchSize', 10) ~= ARGV[10]
        or field(root, 'shardPlanBatchCount', 4) ~= ARGV[11] or field(root, 'shardPlanPayloadBytes', 10) ~= ARGV[13] then
    return {failure or 'PLAN_MISMATCH'}
end
local created = number(root, 'createdAt')
local nextWatch = number(root, 'nextWatchAt')
-- 看门点可由其它协调节点推进；成对坐标仅确认根索引完整，普通根的等待截止仍来自原提交时刻。
if created <= 0 or created > committedAt or number(root, 'committedAt') ~= committedAt
        or number(root, 'commitPreparedAt') ~= committedAt or number(root, 'createDeadlineAt') ~= createDeadline
        or field(root, 'commitEventId', 41) ~= ARGV[7]
        or nextWatch < committedAt or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= nextWatch then
    return {failure or 'STORAGE_MISMATCH'}
end
if number(root, 'createdShardCount') ~= total then
    return {failure or 'INCOMPLETE'}
end
for _, name in ipairs({'deliveryCursor', 'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if number(root, name) ~= 0 then
        return {failure or 'STATE_MISMATCH'}
    end
end
if failure then
    return {failure}
end
local markers = {}
for index = 0, batchCount - 1 do
    local digest = field(root, 'shardBatch:' .. tostring(index), 64)
    if not digest or string.len(digest) ~= 64 or not string.match(digest, '^[0-9a-f]+$') then
        return {failure or 'INCOMPLETE'}
    end
    markers[index + 1] = digest
end
-- 桶、watch、事件与全部初态分片必须存活到固定等待截止，转换不替它们自动续期。
for _, key in ipairs(KEYS) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl <= waitDeadline - now then
        return {'RETENTION_LIMIT'}
    end
end
local assignment = {'seq', 'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId'}
local singleLimit = tonumber(ARGV[31])
if not singleLimit or singleLimit <= 0 then
    return {'LIMIT'}
end
for index = 0, total - 1 do
    local key, cursor = KEYS[index + 4], 33 + index * 6
    -- 此阶段只交接等待责任，要求原分配和控制初态，正文身份仍由完整计划及后续投递门禁承担。
    if redis.call('HLEN', key) ~= 26 then
        return {'STORAGE_MISMATCH'}
    end
    for offset, name in ipairs(assignment) do
        local expected = ARGV[cursor + offset - 1]
        if field(key, name, string.len(expected)) ~= expected then
            return {failure or 'CONFLICT'}
        end
    end
    local expected = {
        fanoutId = ARGV[1],
        rootRunId = ARGV[15],
        workerName = ARGV[19],
        contractRevision = ARGV[20],
        schemaId = ARGV[21],
        wireCodec = ARGV[22],
        shardIndex = tostring(index),
        shardTotal = ARGV[12],
        snapshotId = ARGV[17],
        schedulerQualifier = ARGV[30],
        protocolVersion = ARGV[32],
        shardPlanDigest = ARGV[3],
        shardBatchDigest = markers[math.floor(index / batchSize) + 1],
        state = 'AWAITING_RECEIPT',
        attempt = '0',
        assignmentEpoch = '0',
        assignmentCount = '1',
        receiptRetryCount = '0',
        readyWakeupCount = '0'
    }
    for name, value in pairs(expected) do
        if field(key, name, string.len(value)) ~= value then
            return {failure or 'CONFLICT'}
        end
    end
    local protocol = number(key, 'protocolVersion')
    if protocol <= 0 then
        return {failure or 'IDENTITY_MISMATCH'}
    end
    if failure then
        return {failure}
    end
    if redis.call('HEXISTS', key, 'parameterPayload') ~= 1
            or redis.call('HSTRLEN', key, 'parameterPayload') > math.floor((singleLimit + 2) / 3) * 4 then
        return {'LIMIT'}
    end
end
local eventId = ARGV[7]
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
return {'OK', string.format('%.0f', now), string.format('%.0f', waitDeadline)}
