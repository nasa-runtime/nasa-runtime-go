-- 业务作用：在原创建截止内发布一个已冻结完整计划的分片批次，以根批次证据与计数共同确认发布完成。
-- KEYS首项为根，随后为本批分片，最后为roots/watch；ARGV保留共同4+15*N项并附可信计划、批次及原创建合同。
-- 返回OK、新增数、已确认总数，或固定拒绝；任何可预测拒绝先于首写，意外失败仍可能留下未确认分片。
local maximum = 9007199254740991
local count = tonumber(ARGV[2])
if not count or count <= 0 or count > 1024 or count ~= math.floor(count) or #KEYS ~= count + 2 then
    return {'LIMIT'}
end
local tail = 5 + count * 15
if #ARGV ~= tail + 29 then
    return {'LIMIT'}
end
local planDigest, batchDigest = ARGV[tail], ARGV[tail + 1]
local beginDigest, preparedDigest = ARGV[tail + 2], ARGV[tail + 3]
local deadline = tonumber(ARGV[tail + 4])
local batchSize, batchCount = tonumber(ARGV[tail + 5]), tonumber(ARGV[tail + 6])
local batchIndex, offset = tonumber(ARGV[tail + 7]), tonumber(ARGV[tail + 8])
local total = tonumber(ARGV[tail + 9])
local singleLimit, totalLimit, payloadBytes = tonumber(ARGV[tail + 10]), tonumber(ARGV[tail + 11]), tonumber(ARGV[tail + 12])
local contract = tail + 13
if not batchSize or batchSize <= 0 or batchSize > 2147483647 or batchSize ~= math.floor(batchSize)
        or not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or not batchCount or batchCount ~= math.floor((total - 1) / batchSize) + 1
        or not batchIndex or batchIndex < 0 or batchIndex >= batchCount or batchIndex ~= math.floor(batchIndex)
        or offset ~= batchIndex * batchSize or count ~= math.min(batchSize, total - offset)
        or not singleLimit or singleLimit < 0 or not totalLimit or totalLimit < singleLimit
        or not payloadBytes or payloadBytes < 0 or payloadBytes > totalLimit then
    return {'LIMIT'}
end
-- 全部可能写入的坐标先检查类型，批次后部损坏不能留下前部已写但根计数未确认的材料。
for index = 1, #KEYS do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        if actual == 'none' then
            return {'STATE_MISMATCH'}
        end
        if actual ~= 'hash' then
            return {'STORAGE_MISMATCH'}
        end
    elseif index == #KEYS then
        if actual ~= 'zset' then
            return {'STORAGE_MISMATCH'}
        end
    elseif actual ~= 'none' and actual ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
end
local failure

-- field 业务作用：只读取固定控制字段及原请求允许的有界数据，损坏大字段不能放大发布工作。
-- 参数说明：
-- - key：已经验证类型的固定HASH。
-- - name：冻结字段或有界批次证据名。
-- - limit：允许读取的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不继续写入。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：复验创建计数及控制数值的共同精确整数，禁止缺席或歧义文本成为发布依据。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - name：必须存在的固定数值字段。
-- 返回：规范非负精确整数；非法记录STORAGE_MISMATCH，不补零或变更已有材料。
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
        or deadline - now > tonumber(ARGV[contract + 13]) then
    return {'CLOCK_MISMATCH'}
end
-- 新分片只能占用普通根原创建窗口，跨槽证明或前序批次不能重新计时。
if deadline <= now then
    return {'DEADLINE_EXPIRED'}
end
local rootFields = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
if field(KEYS[1], 'state', 32) ~= 'CREATING' then
    return {failure or 'STATE_MISMATCH'}
end
if field(KEYS[1], 'beginIntentDigest', 64) ~= beginDigest
        or field(KEYS[1], 'rootPrepareIntentDigest', 64) ~= preparedDigest then
    return {failure or 'INTENT_MISMATCH'}
end
for index, name in ipairs(rootFields) do
    local expected = ARGV[contract + index - 1]
    if field(KEYS[1], name, string.len(expected)) ~= expected then
        return {failure or 'CONFLICT'}
    end
end
local createdAt = number(KEYS[1], 'createdAt')
local storedDeadline = number(KEYS[1], 'createDeadlineAt')
local nextWatch = number(KEYS[1], 'nextWatchAt')
local createdCount = number(KEYS[1], 'createdShardCount')
local delivery = number(KEYS[1], 'deliveryCursor')
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if number(KEYS[1], name) ~= 0 then
        failure = failure or 'STORAGE_MISMATCH'
    end
end
local watch = tonumber(redis.call('ZSCORE', KEYS[#KEYS], ARGV[contract]))
if failure then
    return {failure}
end
if createdAt <= 0 or createdAt > now or storedDeadline ~= deadline or nextWatch ~= deadline
        or not watch or watch ~= deadline or createdCount > total or delivery ~= 0 then
    return {'STORAGE_MISMATCH'}
end
local ttl = redis.call('PTTL', KEYS[1])
if ttl ~= -1 and ttl <= deadline - now then
    return {'RETENTION_LIMIT'}
end
local storedPlan = field(KEYS[1], 'shardPlanDigest', 64)
local storedSize = field(KEYS[1], 'shardPlanBatchSize', 10)
local storedBatches = field(KEYS[1], 'shardPlanBatchCount', 4)
local storedBytes = field(KEYS[1], 'shardPlanPayloadBytes', 10)
if failure then
    return {failure}
end
-- 全部批次须归属同一完整参数计划，不能在已写前序分片后改正文、成员或分批边界。
if storedPlan then
    if storedPlan ~= planDigest or storedSize ~= ARGV[tail + 5] or storedBatches ~= ARGV[tail + 6]
            or storedBytes ~= ARGV[tail + 12] then
        return {'PLAN_MISMATCH'}
    end
elseif storedSize or storedBatches or storedBytes then
    return {'STORAGE_MISMATCH'}
end
local completed = 0
local marker
-- 已确认计数只能由固定批次证据组成，不能让坏计数在所有分片写入之后才触发错误。
for index = 0, batchCount - 1 do
    local value = field(KEYS[1], 'shardBatch:' .. tostring(index), 64)
    if failure then
        return {failure}
    end
    if value then
        if not storedPlan or string.len(value) ~= 64 or not string.match(value, '^[0-9a-f]+$') then
            return {'STORAGE_MISMATCH'}
        end
        completed = completed + math.min(batchSize, total - index * batchSize)
        if index == batchIndex then
            marker = value
        end
    end
end
if createdCount ~= completed or (not storedPlan and createdCount ~= 0) then
    return {'STORAGE_MISMATCH'}
end
if marker and marker ~= batchDigest then
    return {'CONFLICT'}
end
local shardFields = {'shardIndex', 'fanoutId', 'rootRunId', 'workerName', 'contractRevision',
    'schemaId', 'wireCodec', 'shardTotal', 'seq', 'executionKey', 'targetNodeIdentity',
    'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId', 'parameterPayload'}
local batchBytes = 0
for index = 0, count - 1 do
    local cursor = 5 + index * 15
    local key = KEYS[index + 2]
    local exists = redis.call('EXISTS', key) == 1
    -- 缺少批次证据的已有分片属于未完成发布，不能借重放补根计数；已有证据也必须有全部原分片。
    if (marker and not exists) or (not marker and exists) then
        return {'STORAGE_MISMATCH'}
    end
    if ARGV[cursor] ~= tostring(offset + index) or ARGV[cursor + 8] ~= ARGV[cursor]
            or ARGV[cursor + 1] ~= ARGV[contract] or ARGV[cursor + 2] ~= ARGV[contract + 1]
            or ARGV[cursor + 3] ~= ARGV[contract + 5] or ARGV[cursor + 4] ~= ARGV[contract + 6]
            or ARGV[cursor + 5] ~= ARGV[contract + 7] or ARGV[cursor + 6] ~= ARGV[contract + 8]
            or tonumber(ARGV[cursor + 7]) ~= total or ARGV[1] ~= ARGV[contract + 3]
            or ARGV[3] ~= ARGV[contract + 16] then
        return {'IDENTITY_MISMATCH'}
    end
    local payload = ARGV[cursor + 14]
    local length = string.len(payload)
    local padding = string.sub(payload, -2) == '==' and 2 or (string.sub(payload, -1) == '=' and 1 or 0)
    local bytes = length / 4 * 3 - padding
    if length % 4 ~= 0 or bytes < 0 or bytes > singleLimit then
        return {'LIMIT'}
    end
    batchBytes = batchBytes + bytes
    if batchBytes > payloadBytes then
        return {'LIMIT'}
    end
    if marker then
        for fieldIndex, name in ipairs(shardFields) do
            local expected = ARGV[cursor + fieldIndex - 1]
            if field(key, name, string.len(expected)) ~= expected then
                return {failure or 'CONFLICT'}
            end
        end
        if field(key, 'snapshotId', 32) ~= ARGV[1] or field(key, 'schedulerQualifier', 128) ~= ARGV[3]
                or field(key, 'protocolVersion', 16) ~= ARGV[4]
                or field(key, 'shardPlanDigest', 64) ~= planDigest or field(key, 'shardBatchDigest', 64) ~= batchDigest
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
        local shardTTL = redis.call('PTTL', key)
        if shardTTL ~= -1 and shardTTL <= deadline - now then
            return {'RETENTION_LIMIT'}
        end
    end
end
if marker then
    return {'OK', '0', string.format('%.0f', createdCount)}
end
-- 完整计划先绑定根，再写分片；中断后的相同计划仍可辨识，不允许另一份正文接管已有部分写入。
if not storedPlan then
    redis.call('HSET', KEYS[1], 'shardPlanDigest', planDigest,
        'shardPlanBatchSize', ARGV[tail + 5], 'shardPlanBatchCount', ARGV[tail + 6],
        'shardPlanPayloadBytes', ARGV[tail + 12])
end
for index = 0, count - 1 do
    local cursor = 5 + index * 15
    redis.call('HSET', KEYS[index + 2],
        'fanoutId', ARGV[cursor + 1], 'rootRunId', ARGV[cursor + 2],
        'schedulerQualifier', ARGV[3], 'protocolVersion', ARGV[4], 'snapshotId', ARGV[1],
        'workerName', ARGV[cursor + 3], 'contractRevision', ARGV[cursor + 4],
        'schemaId', ARGV[cursor + 5], 'wireCodec', ARGV[cursor + 6],
        'shardIndex', ARGV[cursor], 'shardTotal', ARGV[cursor + 7], 'seq', ARGV[cursor + 8],
        'executionKey', ARGV[cursor + 9], 'targetNodeIdentity', ARGV[cursor + 10],
        'targetStartupId', ARGV[cursor + 11], 'targetHeartbeatRevision', ARGV[cursor + 12],
        'originExecutorId', ARGV[cursor + 13], 'parameterPayload', ARGV[cursor + 14],
        'state', 'AWAITING_RECEIPT', 'attempt', '0', 'assignmentEpoch', '0', 'assignmentCount', '1',
        'receiptRetryCount', '0', 'readyWakeupCount', '0',
        'shardPlanDigest', planDigest, 'shardBatchDigest', batchDigest)
end
local nextCount = createdCount + count
-- 计数与本批证据必须在同一条根写入中发布，异常不能留下“已计数但未标记”的可重放窗口。
redis.call('HSET', KEYS[1], 'createdShardCount', string.format('%.0f', nextCount),
    'shardBatch:' .. tostring(batchIndex), batchDigest)
return {'OK', tostring(count), string.format('%.0f', nextCount)}
