-- 业务作用：在完整取消保护内核对原创建计划、完整批次账本与全量物理控制记录，未确认的缺席只形成观察。
-- KEYS为root/watch/receipts/ready/leases及原序全量shard；ARGV沿用全量取消观察并追加无业务正文的原计划JSON。
-- 返回完整元数据、PUBLICATION_CHECKED及逐批确认，或单项拒绝；不写索引、stub、计数、事件、状态或物理过期。
local allKeys, allArgs = KEYS, ARGV
local total = tonumber(ARGV[10])
local metadataSize = 21 + (total or 0) * 2
if not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or #allKeys ~= 5 + total or #allArgs ~= metadataSize + 1
        or ARGV[18] ~= '0' or tonumber(ARGV[19]) ~= total
        or string.len(allArgs[metadataSize + 1]) > 4194304 then
    return {'LIMIT'}
end
local decoded, expected = pcall(cjson.decode, allArgs[metadataSize + 1])
if not decoded or type(expected) ~= 'table' or type(expected.Contract) ~= 'table' or #expected.Contract ~= 16
        or type(expected.Batches) ~= 'table' or type(expected.Shards) ~= 'table' or #expected.Shards ~= total
        or type(expected.BatchSize) ~= 'number' or expected.BatchSize < 1 or expected.BatchSize ~= math.floor(expected.BatchSize)
        or type(expected.BatchCount) ~= 'number' or expected.BatchCount ~= math.floor((total - 1) / expected.BatchSize) + 1
        or #expected.Batches ~= expected.BatchCount or type(expected.PayloadBytes) ~= 'number'
        or expected.PayloadBytes < 0 or expected.PayloadBytes > 9007199254740991 or expected.PayloadBytes ~= math.floor(expected.PayloadBytes) then
    return {'LIMIT'}
end
local KEYS, ARGV = {allKeys[1], allKeys[2]}, {}
for index = 1, metadataSize do
    ARGV[index] = allArgs[index]
end
for index = 1, total do
    KEYS[index + 2] = allKeys[index + 5]
end
for index = 3, 5 do
    local kind = redis.call('TYPE', allKeys[index]).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', allKeys[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
for index = 6, #allKeys do
    if redis.call('TYPE', allKeys[index]).ok == 'hash' and redis.call('PTTL', allKeys[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end

-- observe 业务作用：在同次Lua中保留完整取消保护、Action修订与原序物理控制投影，计划核对不能跨网络拼接。
-- 参数说明: 无。
-- 返回：完整元数据或固定拒绝，不读取业务正文或建立执行权。
local function observe()
    -- CANCEL_METADATA_READER
end

local observed = observe()
if observed[1] ~= 'OK' then
    return observed
end
local failure, used = nil, 0

-- field 业务作用：只读有界的创建计划与发布控制字段，损坏元数据不能扩张观察预算。
-- 参数说明：
-- - key：原根或原序分片HASH。
-- - name：明确白名单字段。
-- - limit：该字段允许读取的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取超量正文或补控制事实。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

local root = allKeys[1]
if type(expected.Deadline) ~= 'string' then
    return {'LIMIT'}
end
local deadline = tonumber(expected.Deadline)
if not deadline or deadline <= 0 or deadline > 9007199254740991
        or not string.match(expected.Deadline, '^[1-9][0-9]*$') then
    return {'LIMIT'}
end
if field(root, 'createDeadlineAt', 16) ~= expected.Deadline then
    return {failure or 'INTENT_MISMATCH'}
end
local names = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
for index, name in ipairs(names) do
    local value = expected.Contract[index]
    if type(value) ~= 'string' or string.len(value) > 4096 then
        return {'LIMIT'}
    end
    if field(root, name, string.len(value)) ~= value then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
for _, item in ipairs({{'beginIntentDigest', expected.BeginDigest}, {'rootPrepareIntentDigest', expected.PrepareDigest}}) do
    if type(item[2]) ~= 'string' or string.len(item[2]) ~= 64 or not string.match(item[2], '^[0-9a-f]+$') then
        return {'LIMIT'}
    end
    if field(root, item[1], 64) ~= item[2] then
        return {failure or 'INTENT_MISMATCH'}
    end
end
-- Commit的任一首写都会留下独立发布责任，不能在保护后把它解释为从未开放投递的创建根。
for _, name in ipairs({'commitIntentDigest', 'commitPreparedAt', 'commitEventId', 'committedAt'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'COMMIT_PRESENT'}
    end
end
local allowCreatingFinalized = false
-- CREATING_FINALIZATION_PUBLICATION_POLICY
-- 普通观察始终拒绝最终发布责任；只有专用最终采用入口在完整后置复验之前允许读取已取消根。
if not allowCreatingFinalized then
    for _, name in ipairs({'cancelFinalizationKind', 'cancelFinalizationIntentDigest', 'cancelFinalizationStartedAt',
            'cancelFinalizationCompletedDigest', 'cancelFinalizationCompletedAt', 'cancelFinalizationEventId'}) do
        if redis.call('HEXISTS', root, name) == 1 then
            return {'PUBLICATION_MISMATCH'}
        end
    end
end
local allowCreatingReconciled = false
-- 专用对账采用会独立完整核对标记，普通观察和最终化仍拒绝非零对账字段。
-- CREATING_RECONCILIATION_PUBLICATION_POLICY
for _, name in ipairs({'expireAt', 'cleanupCursor', 'reconciledAt'}) do
    local value = field(root, name, 16)
    if value and value ~= '0' and not (allowCreatingFinalized and name == 'expireAt')
            and not (allowCreatingReconciled and name == 'reconciledAt') then
        return {failure or 'PUBLICATION_MISMATCH'}
    end
end
if field(root, 'deliveryCursor', 16) ~= '0' then
    return {failure or 'PUBLICATION_MISMATCH'}
end
local storedPlan = field(root, 'shardPlanDigest', 64)
local planFields = {
    {'shardPlanBatchSize', string.format('%.0f', expected.BatchSize)},
    {'shardPlanBatchCount', string.format('%.0f', expected.BatchCount)},
    {'shardPlanPayloadBytes', string.format('%.0f', expected.PayloadBytes)}
}
if type(expected.PlanDigest) ~= 'string' or string.len(expected.PlanDigest) ~= 64 or not string.match(expected.PlanDigest, '^[0-9a-f]+$') then
    return {'LIMIT'}
end
if storedPlan and storedPlan ~= expected.PlanDigest then
    return {failure or 'LEDGER_MISMATCH'}
end
for _, item in ipairs(planFields) do
    local value = field(root, item[1], 16)
    if (storedPlan and value ~= item[2]) or (not storedPlan and value) then
        return {failure or 'LEDGER_MISMATCH'}
    end
end
local flags, created, cancelled = {}, 0, 0
local now = tonumber(observed[2])
local createdAt = field(root, 'createdAt', 16)
local createdTime = createdAt and tonumber(createdAt)
if not createdTime or createdTime <= 0 or createdTime > now or createdTime >= deadline or not string.match(createdAt, '^[1-9][0-9]*$') then
    return {failure or 'PUBLICATION_MISMATCH'}
end
for batch = 1, expected.BatchCount do
    local digest = expected.Batches[batch]
    if type(digest) ~= 'string' or string.len(digest) ~= 64 or not string.match(digest, '^[0-9a-f]+$') then
        return {'LIMIT'}
    end
    local marker = field(root, 'shardBatch:' .. tostring(batch - 1), 64)
    if marker and (not storedPlan or marker ~= digest) then
        return {failure or 'LEDGER_MISMATCH'}
    end
    flags[batch] = marker and '1' or '0'
    local first = (batch - 1) * expected.BatchSize
    local count = math.min(expected.BatchSize, total - first)
    if marker then
        created = created + count
    end
    for offset = 1, count do
        local index = first + offset
        local row, route = observed[12][index], expected.Shards[index]
        if type(route) ~= 'table' or #route ~= 6 then
            return {'LIMIT'}
        end
        for _, value in ipairs(route) do
            if type(value) ~= 'string' or string.len(value) > 512 then
                return {'LIMIT'}
            end
        end
        if route[1] ~= string.format('%.0f', index - 1) then
            return {'IDENTITY_MISMATCH'}
        end
        -- 保护已经封闭新Add及执行，但缺席本身不能掩盖已确认批次的记录丢失或未确认批次的部分发布。
        if not marker and row[1] ~= 'ABSENT' then
            return {failure or 'UNCONFIRMED'}
        end
        if marker and row[1] ~= 'PRESENT' then
            return {failure or 'LEDGER_MISMATCH'}
        end
        local member = ARGV[1] .. ':' .. route[1]
        for control = 3, 5 do
            if redis.call('ZSCORE', allKeys[control], member) then
                return {'PUBLICATION_MISMATCH'}
            end
        end
        if marker then
            local key = allKeys[index + 5]
            if field(key, 'shardPlanDigest', 64) ~= expected.PlanDigest or field(key, 'shardBatchDigest', 64) ~= digest
                    or row[2] ~= route[1] or row[3] ~= route[2] or row[4] ~= route[3]
                    or row[5] ~= route[4] or row[6] ~= route[5] or row[15] ~= route[6]
                    or row[7] ~= '0' or row[8] ~= '1' or row[10] ~= '0'
                    or (row[11] and row[11] ~= '0') or (row[12] and row[12] ~= '')
                    or (row[13] and row[13] ~= '0' and row[13] ~= '')
                    or (row[14] and row[14] ~= '') or row[16] ~= '0' or row[17] ~= '0'
                    or (row[18] and row[18] ~= '0') then
                return {failure or 'PUBLICATION_MISMATCH'}
            end
            if row[9] == 'CANCELLED' then
                local finished = row[19] and tonumber(row[19])
                if not finished or finished <= 0 or finished > now or not string.match(row[19], '^[1-9][0-9]*$') or row[20] ~= 'CANCELLED' then
                    return {'PUBLICATION_MISMATCH'}
                end
                cancelled = cancelled + 1
            elseif row[9] ~= 'AWAITING_RECEIPT' or (row[19] and row[19] ~= '0') or (row[20] and row[20] ~= '') then
                return {'PUBLICATION_MISMATCH'}
            end
        end
    end
end
if failure then
    return {failure}
end
if tonumber(observed[6]) ~= created or observed[7] ~= '0' or observed[8] ~= '0'
        or observed[9] ~= '0' or observed[10] ~= '0' or tonumber(observed[11]) ~= cancelled then
    return {'LEDGER_MISMATCH'}
end
observed[14], observed[15] = 'PUBLICATION_CHECKED', flags
return observed
