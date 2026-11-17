-- 业务作用：在完整创建取消保护及全量发布控制内，只取消本批真实成员并独立登记缺席责任，不生成业务分片stub。
-- KEYS沿原root/watch/receipts/ready/leases及全量原序分片；ARGV沿全量发布观察并追加原请求JSON、动作摘要、共同账摘要、清理批量及再扫描间隔。
-- 返回完整十项本批确认、严格采用或单项拒绝；任一批的部分意图阻止全部后续批次，不补账、发布根终态或释放普通根责任。
local maximum = 9007199254740991
local allKeys, operationArgs = KEYS, ARGV
local total = tonumber(ARGV[10])
local readSize = 22 + (total or 0) * 2
if not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or #allKeys ~= 5 + total or #operationArgs ~= readSize + 5
        or string.len(operationArgs[readSize + 1]) > 33554432 then
    return {'LIMIT'}
end

-- integer 业务作用：限定动作范围和持久账的共同精确整数，缺席或歧义不能构成完整后置。
-- 参数说明：
-- - text：固定控制字段的原文本。
-- - positive：业务要求严格正值时为true。
-- 返回：规范精确整数或nil，不补零、裁剪或重新计算历史时刻。
local function integer(text, positive)
    if type(text) ~= 'string' or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (positive and value == 0) then
        return nil
    end
    return value
end

-- digest 业务作用：限制动作和跨批共同账的摘要形状，裸状态或任意文本不能冒充完整意图。
-- 参数说明：
-- - text：明确传入或持久化的SHA256文本。
-- 返回：仅64字符小写hex为true，不赋予单凭摘要写入或清理的权威。
local function digest(text)
    return type(text) == 'string' and string.len(text) == 64 and string.match(text, '^[0-9a-f]+$') ~= nil
end

local ok, expected = pcall(cjson.decode, operationArgs[readSize + 1])
local intent, ledger = operationArgs[readSize + 2], operationArgs[readSize + 3]
local batchSize, rescan = integer(operationArgs[readSize + 4], true), integer(operationArgs[readSize + 5], true)
if not ok or type(expected) ~= 'table' or type(expected.Publication) ~= 'table'
        or type(expected.Publication.Batch) ~= 'table' or type(expected.Publication.Batch.Root) ~= 'table'
        or type(expected.Publication.Batch.Shards) ~= 'table' or #expected.Publication.Batch.Shards ~= total
        or type(expected.Publication.PublishedBatches) ~= 'table' or type(expected.Keys) ~= 'table' or #expected.Keys ~= #allKeys
        or not digest(intent) or not digest(ledger) or expected.IntentDigest ~= intent or not batchSize or not rescan then
    return {'LIMIT'}
end
local source = expected.Publication.Batch
local batchCount = math.floor((total - 1) / batchSize) + 1
local batchIndex, start, count = expected.BatchIndex, expected.Start, expected.Count
if type(batchIndex) ~= 'number' or batchIndex < 0 or batchIndex >= batchCount or batchIndex ~= math.floor(batchIndex)
        or expected.BatchCount ~= batchCount or start ~= batchIndex * batchSize or count ~= math.min(batchSize, total - start)
        or source.Start ~= 0 or source.Count ~= total or source.Root.ShardTotal ~= total or source.Root.FanoutID ~= ARGV[1]
        or type(expected.Publication.UnconfirmedAbsentShardCount) ~= 'number' or expected.Publication.UnconfirmedAbsentShardCount <= 0 then
    return {'LIMIT'}
end
for index, key in ipairs(allKeys) do
    if expected.Keys[index] ~= key then
        return {'IDENTITY_MISMATCH'}
    end
end
local ARGV = {}
for index = 1, readSize do
    ARGV[index] = operationArgs[index]
end

-- observe 业务作用：在任何副作用前同次核对原创建计划、取消保护、全部物理控制与执行索引，不能只核对本批或凭缺席取得权威。
-- 参数说明: 无。
-- 返回：完整当前全量发布观察或固定拒绝，不读取业务正文或写入持久记录。
local function observe()
    -- CREATING_PUBLICATION_READER
end

local observed = observe()
if observed[1] ~= 'OK' then
    local mapped = {
        LEDGER_MISMATCH = 'STORAGE_MISMATCH',
        PUBLICATION_MISMATCH = 'STORAGE_MISMATCH',
        UNCONFIRMED = 'INCOMPLETE',
        COMMIT_PRESENT = 'INTENT_MISMATCH'
    }
    return {mapped[observed[1]] or observed[1]}
end
local now = integer(observed[2], true)
if not now or type(source.RedisNow) ~= 'number' or source.RedisNow > now
        or source.RedisNow < source.ProtectedAt then
    return {'CLOCK_MISMATCH'}
end
local root, failure, used = allKeys[1], nil, 0

-- field 业务作用：限制独立批次账与逐片动作归属的读取工作，超量材料不能扩张首写前门禁。
-- 参数说明：
-- - key：原根或已确认存在的原序分片HASH。
-- - name：固定策略或有界批次编号派生的字段。
-- - limit：单字段最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取超量内容或补写缺席字段。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 1048576 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

local masterNames = {
    'creatingCancelLedgerDigest', 'creatingCancelBatchSize',
    'creatingCancelBatchCount', 'creatingCancelledAbsentCount'
}
local master, masterPresent = {}, 0
for index, name in ipairs(masterNames) do
    master[index] = field(root, name, index == 1 and 64 or 16) or false
    if master[index] then
        masterPresent = masterPresent + 1
    end
end
if failure then
    return {failure}
end
if masterPresent ~= 0 and (masterPresent ~= #masterNames or master[1] ~= ledger
        or master[2] ~= operationArgs[readSize + 4] or master[3] ~= string.format('%.0f', batchCount)) then
    return {'INTENT_MISMATCH'}
end
local absentTotal = masterPresent == 0 and 0 or integer(master[4], false)
if absentTotal == nil then
    return {'STORAGE_MISMATCH'}
end
local targetProof, registered, ownCancelled, completedBatches = nil, 0, 0, 0
for batch = 0, batchCount - 1 do
    local prefix = 'creatingCancelBatch:' .. tostring(batch)
    local names = {prefix .. ':pendingDigest', prefix .. ':startedAt', prefix .. ':completedProof', prefix .. ':completedDigest'}
    local values, present = {}, 0
    for index, name in ipairs(names) do
        values[index] = field(root, name, index == 3 and 512 or (index == 2 and 16 or 64)) or false
        if values[index] then
            present = present + 1
        end
    end
    if failure then
        return {failure}
    end
    if present ~= 0 then
        -- 任一批的部分意图都保留独立责任，不能以选择另一范围绕过或补齐已经发生的副作用。
        if masterPresent == 0 or present ~= #names or not digest(values[1]) or values[1] ~= values[4] then
            return {'STORAGE_MISMATCH'}
        end
        local decoded, proof = pcall(cjson.decode, values[3])
        if not decoded or type(proof) ~= 'table' or #proof ~= 6 or proof[1] ~= values[1] or proof[2] ~= values[2] then
            return {'STORAGE_MISMATCH'}
        end
        local applied, watch = integer(proof[2], true), integer(proof[3], true)
        local cancelled, absent, already = integer(proof[4], false), integer(proof[5], false), integer(proof[6], false)
        if not applied or not watch or not cancelled or not absent or not already or applied > now
                or applied < tonumber(observed[3]) or rescan > maximum - applied or watch ~= applied + rescan then
            return {'STORAGE_MISMATCH'}
        end
        local first, size = batch * batchSize, math.min(batchSize, total - batch * batchSize)
        local physical, missing, owned = 0, 0, 0
        for index = first + 1, first + size do
            local row = observed[12][index]
            if row[1] == 'ABSENT' then
                missing = missing + 1
            elseif row[1] == 'PRESENT' and row[9] == 'CANCELLED' then
                physical = physical + 1
                local owner = field(allKeys[index + 5], 'creatingCancelIntentDigest', 64)
                if owner == values[1] then
                    owned = owned + 1
                elseif owner then
                    return {failure or 'STORAGE_MISMATCH'}
                end
            else
                return {'STORAGE_MISMATCH'}
            end
        end
        if missing ~= absent or physical ~= cancelled + already or owned ~= cancelled then
            return {failure or 'STORAGE_MISMATCH'}
        end
        registered, ownCancelled = registered + absent, ownCancelled + cancelled
        completedBatches = completedBatches + 1
        if batch == batchIndex then
            targetProof = proof
        end
    else
        -- 分片动作标记只会在本批pending之后写入，缺少本批证据不能让另一范围忽略这段未决责任。
        local first, size = batch * batchSize, math.min(batchSize, total - batch * batchSize)
        for index = first + 1, first + size do
            if observed[12][index][1] == 'PRESENT' and field(allKeys[index + 5], 'creatingCancelIntentDigest', 64) ~= nil then
                return {failure or 'STORAGE_MISMATCH'}
            end
        end
    end
end
if failure then
    return {failure}
end
-- 主策略和首批pending同次发布，只有主字段而没有任何完整批次不是可继续的初始状态。
if masterPresent ~= 0 and completedBatches == 0 then
    return {'STORAGE_MISMATCH'}
end
if registered ~= absentTotal or registered > expected.Publication.UnconfirmedAbsentShardCount or ownCancelled > tonumber(observed[11]) then
    return {'STORAGE_MISMATCH'}
end
local adopted = targetProof ~= nil
if adopted and targetProof[1] ~= intent then
    return {'INTENT_MISMATCH'}
end
-- 历史采用保留原watch，不重新取得窗口；只有新动作需要在首写前证明精确加法仍有空间。
if not adopted and rescan > maximum - now then
    return {'LIMIT'}
end
local applied = adopted and integer(targetProof[2], true) or now
local watch = adopted and integer(targetProof[3], true) or now + rescan
local mismatch = adopted and 'ADOPTION_UNAVAILABLE' or 'STALE'
if observed[4] ~= source.SnapshotID or tonumber(observed[3]) ~= source.ProtectedAt
        or tonumber(observed[5]) ~= (adopted and watch or source.NextWatchAt)
        or tonumber(observed[6]) ~= source.CreatedShardCount or #observed[15] ~= #expected.Publication.PublishedBatches then
    return {mismatch}
end
for index, flag in ipairs(expected.Publication.PublishedBatches) do
    if type(flag) ~= 'boolean' or observed[15][index] ~= (flag and '1' or '0') then
        return {mismatch}
    end
end
local actionNames = {
    'Revision', 'IntentDigest', 'StartedAt', 'CompletedAt', 'Start',
    'Count', 'NextCursor', 'NextWatchAt', 'Cancelled', 'Signalled'
}
if type(source.Action) ~= 'table' then
    return {'LIMIT'}
end
for index, name in ipairs(actionNames) do
    local value = source.Action[name]
    if index == 2 then
        if observed[13][index] ~= value then
            return {mismatch}
        end
    elseif type(value) ~= 'number' or tonumber(observed[13][index]) ~= value then
        return {mismatch}
    end
end
local properties = {
    'Seq', 'ExecutionKey', 'TargetNodeIdentity', 'TargetStartupID', 'TargetHeartbeatRevision',
    'AssignmentEpoch', 'AssignmentCount', 'State', 'Attempt', 'AttemptToken', 'Owner',
    'LeaseUntil', 'InboxMessageID', 'OriginExecutorID', 'ReceiptRetryCount',
    'ReadyWakeupCount', 'CancelRequestedAt', 'FinishedAt', 'ResultCode'
}
local cancelled, absent, already = 0, 0, 0
for index = 1, total do
    local previous, row = source.Shards[index], observed[12][index]
    if type(previous) ~= 'table' or type(previous.Exists) ~= 'boolean' or previous.Seq ~= index - 1 then
        return {'LIMIT'}
    end
    local selected = index > start and index <= start + count
    if not previous.Exists then
        if row[1] ~= 'ABSENT' then
            return {mismatch}
        end
        if selected then
            absent = absent + 1
        end
    else
        if row[1] ~= 'PRESENT' then
            return {mismatch}
        end
        if selected then
            if previous.State == 'AWAITING_RECEIPT' then
                cancelled = cancelled + 1
            elseif previous.State == 'CANCELLED' then
                already = already + 1
            else
                return {'STORAGE_MISMATCH'}
            end
            local owner = field(allKeys[index + 5], 'creatingCancelIntentDigest', 64)
            if adopted and previous.State == 'AWAITING_RECEIPT' then
                if owner ~= intent then
                    return {failure or 'ADOPTION_UNAVAILABLE'}
                end
            elseif owner then
                return {failure or 'STORAGE_MISMATCH'}
            end
        end
        for offset, name in ipairs(properties) do
            local value = previous[name]
            if adopted and selected and previous.State == 'AWAITING_RECEIPT' then
                if name == 'State' or name == 'ResultCode' then
                    value = 'CANCELLED'
                elseif name == 'FinishedAt' then
                    value = applied
                end
            end
            local actual = row[offset + 1]
            if type(value) == 'number' then
                if actual ~= string.format('%.0f', value) and not (value == 0 and not actual) then
                    return {mismatch}
                end
            elseif (actual or '') ~= (value or '') then
                return {mismatch}
            end
        end
    end
end
if failure then
    return {failure}
end
if cancelled ~= expected.PresentCount - expected.AlreadyCancelledCount or absent ~= expected.AbsentCount
        or already ~= expected.AlreadyCancelledCount or cancelled + absent + already ~= count then
    return {'LIMIT'}
end
local counts = {source.SuccessCount, source.FailedCount, source.DeadCount, source.SkippedCount, source.CancelledCount + (adopted and cancelled or 0)}
for index, value in ipairs(counts) do
    if tonumber(observed[index + 6]) ~= value then
        return {mismatch}
    end
end
if adopted then
    if integer(targetProof[4], false) ~= cancelled or integer(targetProof[5], false) ~= absent or integer(targetProof[6], false) ~= already then
        return {'ADOPTION_UNAVAILABLE'}
    end
    return {
        'ADOPTED', string.format('%.0f', batchIndex), string.format('%.0f', start), string.format('%.0f', count),
        targetProof[4], targetProof[5], targetProof[6], targetProof[2], targetProof[3], observed[2]
    }
end
if absent > expected.Publication.UnconfirmedAbsentShardCount - absentTotal or cancelled > total - tonumber(observed[11]) then
    return {'STORAGE_MISMATCH'}
end
local nowText, watchText = string.format('%.0f', applied), string.format('%.0f', watch)
local proof = cjson.encode({intent, nowText, watchText, string.format('%.0f', cancelled), string.format('%.0f', absent), string.format('%.0f', already)})
if string.len(proof) > 512 then
    return {'LIMIT'}
end
local prefix = 'creatingCancelBatch:' .. tostring(batchIndex)
-- 先保存共同分批策略与本批意图，任何后部失败都留下阻止其它批绕过的未完成责任。
if masterPresent == 0 then
    redis.call('HSET', root,
        masterNames[1], ledger,
        masterNames[2], operationArgs[readSize + 4],
        masterNames[3], string.format('%.0f', batchCount),
        masterNames[4], '0',
        prefix .. ':pendingDigest', intent,
        prefix .. ':startedAt', nowText)
else
    redis.call('HSET', root, prefix .. ':pendingDigest', intent, prefix .. ':startedAt', nowText)
end
for index = start + 1, start + count do
    local previous = source.Shards[index]
    if previous.Exists and previous.State == 'AWAITING_RECEIPT' then
        -- 当前保护已经关闭新执行，只有真实存在且未领取的片写入终态；缺席仅由根上独立账承担，不生成stub。
        redis.call('HSET', allKeys[index + 5],
            'state', 'CANCELLED',
            'finishedAt', nowText,
            'resultCode', 'CANCELLED',
            'errorType', 'CANCELLED',
            'owner', '',
            'leaseUntil', '0',
            'creatingCancelIntentDigest', intent)
    end
end
-- watch先于完整后置，计数及完成标记最后同次发布；异常不得靠重放补齐物理取消与独立缺席账。
redis.call('ZADD', allKeys[2], watchText, ARGV[1])
redis.call('HSET', root,
    'cancelledCount', string.format('%.0f', tonumber(observed[11]) + cancelled),
    'creatingCancelledAbsentCount', string.format('%.0f', absentTotal + absent),
    'nextWatchAt', watchText,
    prefix .. ':completedProof', proof,
    prefix .. ':completedDigest', intent)
return {
    'OK', string.format('%.0f', batchIndex), string.format('%.0f', start), string.format('%.0f', count),
    string.format('%.0f', cancelled), string.format('%.0f', absent), string.format('%.0f', already),
    nowText, watchText, observed[2]
}
