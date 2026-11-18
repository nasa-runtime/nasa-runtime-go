-- 业务作用：保留原创建取消的逐成员归属，完整复验已删前缀、原独立缺席及全部余下物理终态。
-- 本文件只读控制元数据与业务字段长度，不读取消息或参数正文，不删除、确认或补写记录。
local creatingCleanupMaximum = 9007199254740991

-- creatingCleanupInteger 业务作用：限定原线证据中的精确整数，歧义、缺席或越界不能成为成员与动作归属。
-- 参数说明：
-- - text：原固定线字段的规范整数文本。
-- - minimum：该字段允许的最小业务值。
-- 返回：共同精确整数或nil，无读取与持久副作用。
local function creatingCleanupInteger(text, minimum)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value < minimum or value > creatingCleanupMaximum then
        return nil
    end
    return value
end

-- verifyCreatingCleanupMembers 业务作用：首批冻结当前已证明的创建取消归属，后批沿真实已知向量复验剩余原标记，不因前缀删除丢失原责任。
-- 参数说明：
-- - keys：原七控制键及全部原序shard，本批inbox由主动作另行检查。
-- - arguments：原创建最终及严格PEEK参数，逐片稳定身份保持原位置。
-- - wire：原完整创建最终线证据，包含全量物理与缺席、原发布标记及全部动作。
-- - control：原Add固定目标和创建合同，不使用缺席观察的占位目标。
-- - cursor：真实已知前批确认的完整退出前缀长度。
-- - now：本次规范桶时刻，原完成事实不得来自未来。
-- - limits：原配置的业务字段长度预算与最终控制模板。
-- - ownership：前批真实已知零一向量；首次为nil，完整结束不再授予下一批权威。
-- 返回：完整归属向量、其JSON摘要及nil；确定门禁失败返回固定原因。全部退出时向量及摘要为空，不猜测已删除成员的原归属，不写入或结清未知。
local function verifyCreatingCleanupMembers(keys, arguments, wire, control, cursor, now, limits, ownership)
    local total = tonumber(arguments[10])
    if not total or total < 1 or total > 1024 or total ~= math.floor(total)
            or cursor < 0 or cursor > total or cursor ~= math.floor(cursor)
            or type(wire) ~= 'table' or #wire ~= 20 or wire[1] ~= 'OK'
            or wire[14] ~= 'PUBLICATION_CHECKED' or wire[16] ~= 'CREATING_FINAL_CHECKED'
            or type(wire[12]) ~= 'table' or #wire[12] ~= total
            or type(wire[20]) ~= 'table' or type(control) ~= 'table'
            or type(control.Shards) ~= 'table' or #control.Shards ~= total
            or type(control.Contract) ~= 'table' or #control.Contract ~= 16
            or type(control.BatchSize) ~= 'number' or control.BatchSize < 1 or control.BatchSize > 1024
            or control.BatchSize ~= math.floor(control.BatchSize) or type(control.Batches) ~= 'table'
            or #control.Batches ~= math.floor((total - 1) / control.BatchSize) + 1
            or type(wire[15]) ~= 'table' or #wire[15] ~= #control.Batches
            or type(limits.FinalRoot) ~= 'table'
            or type(limits.SingleParameterLimit) ~= 'number' or limits.SingleParameterLimit < 0
            or limits.SingleParameterLimit > 22369624 or limits.SingleParameterLimit ~= math.floor(limits.SingleParameterLimit)
            or type(limits.TotalParameterLimit) ~= 'number' or limits.TotalParameterLimit < 0
            or limits.TotalParameterLimit > math.floor((2147483647 + 2) / 3) * 4 + 4096
            or limits.TotalParameterLimit ~= math.floor(limits.TotalParameterLimit)
            or type(limits.ResultSummaryLimit) ~= 'number' or limits.ResultSummaryLimit < 0
            or limits.ResultSummaryLimit > 2147483647 or limits.ResultSummaryLimit ~= math.floor(limits.ResultSummaryLimit) then
        return nil, nil, 'LIMIT'
    end
    local batchSize = creatingCleanupInteger(wire[18], 1)
    local expectedAbsent = creatingCleanupInteger(wire[19], 1)
    local expectedPhysical = creatingCleanupInteger(wire[11], 0)
    if not batchSize or batchSize > 1024 or not expectedAbsent or not expectedPhysical
            or expectedAbsent + expectedPhysical ~= total or wire[6] ~= wire[11]
            or #wire[20] ~= math.floor((total - 1) / batchSize) + 1 then
        return nil, nil, 'COUNT_MISMATCH'
    end
    if limits.FinalRoot.cancelFinalizationKind ~= 'CREATING' or limits.FinalRoot.creatingCancelLedgerDigest ~= wire[17] or limits.FinalRoot.creatingCancelBatchSize ~= wire[18]
            or limits.FinalRoot.creatingCancelBatchCount ~= string.format('%.0f', #wire[20])
            or limits.FinalRoot.creatingCancelledAbsentCount ~= wire[19]
            or limits.FinalRoot.createdShardCount ~= wire[6] or limits.FinalRoot.cancelledCount ~= wire[11] then
        return nil, nil, 'INTENT_MISMATCH'
    end
    if cursor ~= total and ownership ~= nil and (type(ownership) ~= 'table' or #ownership ~= total)
            or cursor > 0 and cursor < total and ownership == nil then
        return nil, nil, 'INCOMPLETE'
    end
    local rowNames = {'seq', 'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision',
        'assignmentEpoch', 'assignmentCount', 'state', 'attempt', 'attemptToken', 'owner', 'leaseUntil',
        'inboxMessageId', 'originExecutorId', 'receiptRetryCount', 'readyWakeupCount', 'cancelRequestedAt', 'finishedAt', 'resultCode'}
    local rowLimits = {16, 512, 257, 128, 16, 16, 16, 32, 16, 16, 386, 16, 41, 386, 16, 16, 16, 16, 32}
    local numeric = {
        [1] = true,
        [5] = true,
        [6] = true,
        [7] = true,
        [9] = true,
        [10] = true,
        [12] = true,
        [15] = true,
        [16] = true,
        [17] = true,
        [18] = true,
    }
    local allowed = {
        fanoutId = 32,
        rootRunId = 32,
        schedulerQualifier = 128,
        protocolVersion = 16,
        snapshotId = 32,
        workerName = 128,
        contractRevision = 16,
        schemaId = 1024,
        wireCodec = 8,
        shardIndex = 16,
        shardTotal = 16,
        parameterPayload = limits.SingleParameterLimit,
        shardPlanDigest = 64,
        shardBatchDigest = 64,
        cancelBatchIntentDigest = 64,
        creatingCancelIntentDigest = 64,
        receiptDeadlineAt = 16,
        startVisibleAt = 16,
        errorType = 4096,
        resultSummary = limits.ResultSummaryLimit,
    }
    for index, name in ipairs(rowNames) do
        allowed[name] = rowLimits[index]
    end
    local flags, physical, absent, used, payloadBytes, failure = {}, 0, 0, 0, 0, nil

    -- memberField 业务作用：逐字段先限长再读取原控制，损坏字段不能放大当前复验成本或引入业务正文。
    -- 参数说明：
    -- - key：已确认类型和永久寿命的原shard。
    -- - name：原固定协议字段。
    -- - limit：该字段允许读取的最大字节数。
    -- 返回：原文本或nil；超限记录LIMIT，调用者必须在首写前拒绝，不补零或写入。
    local function memberField(key, name, limit)
        local size = redis.call('HSTRLEN', key, name)
        if size > limit or size > 4194304 - used then
            failure = 'LIMIT'
            return nil
        end
        used = used + size
        return redis.call('HGET', key, name) or nil
    end

    for index, row in ipairs(wire[12]) do
        local seq = index - 1
        local planned = control.Shards[index]
        local action = wire[20][math.floor(seq / batchSize) + 1]
        if type(row) ~= 'table' or type(planned) ~= 'table' or #planned ~= 6
                or planned[1] ~= string.format('%.0f', seq) or planned[1] ~= arguments[22 + seq * 2]
                or planned[2] ~= arguments[23 + seq * 2] or type(action) ~= 'table' or #action ~= 9 then
            return nil, nil, 'IDENTITY_MISMATCH'
        end
        if row[1] == 'PRESENT' and #row == 20 then
            -- 原线投影以null或false表示未保存的可选空控制；仅这些字段沿原Go解释保留零值，不能补出成员或活租约。
            local normalized = {}
            for column = 1, 20 do
                normalized[column] = row[column]
            end
            for _, column in ipairs({11, 13, 18, 19}) do
                local value = normalized[column]
                if value == nil or value == false or value == cjson.null or value == '' then
                    normalized[column] = '0'
                end
            end
            for _, column in ipairs({12, 14, 20}) do
                local value = normalized[column]
                if value == nil or value == false or value == cjson.null then
                    normalized[column] = ''
                end
            end
            row = normalized
        end
        local exists = row[1] == 'PRESENT'
        local addBatch = math.floor(seq / control.BatchSize) + 1
        local published = wire[15][addBatch]
        if (published ~= '0' and published ~= '1') or exists ~= (published == '1') then
            return nil, nil, 'COUNT_MISMATCH'
        end
        if exists then
            if #row ~= 20 or row[2] ~= planned[1] or row[3] ~= planned[2]
                    or row[4] ~= planned[3] or row[5] ~= planned[4] or row[6] ~= planned[5] or row[15] ~= planned[6]
                    or row[9] ~= 'CANCELLED' or row[20] ~= 'CANCELLED' or row[12] ~= '' or row[13] ~= '0' then
                return nil, nil, 'STORAGE_MISMATCH'
            end
            local finished = creatingCleanupInteger(row[19], 1)
            if not finished or finished > now then
                return nil, nil, 'CLOCK_MISMATCH'
            end
            physical = physical + 1
        elseif #row ~= 1 or row[1] ~= 'ABSENT' then
            return nil, nil, 'STORAGE_MISMATCH'
        else
            absent = absent + 1
        end
        local member = arguments[1] .. ':' .. planned[1]
        for position = 5, 7 do
            if redis.call('ZSCORE', keys[position], member) then
                return nil, nil, 'INDEX_MISMATCH'
            end
        end
        local key = keys[7 + index]
        local kind = redis.call('TYPE', key).ok
        if index <= cursor or not exists then
            -- 已知退出前缀和原独立缺席都必须继续缺席，不能把迟到发布当作本批可删除目标。
            if kind ~= 'none' then
                return nil, nil, 'INCOMPLETE'
            end
            flags[index] = cursor == total and '0' or (ownership and ownership[index] or '0')
        else
            if kind ~= 'hash' then
                return nil, nil, kind == 'none' and 'INCOMPLETE' or 'STORAGE_MISMATCH'
            end
            if redis.call('PTTL', key) ~= -1 then
                return nil, nil, 'RETENTION_LIMIT'
            end
            local count, found = redis.call('HLEN', key), 0
            if count > 128 then
                return nil, nil, 'LIMIT'
            end
            for name, limit in pairs(allowed) do
                local size = redis.call('HSTRLEN', key, name)
                if size > limit then
                    return nil, nil, 'LIMIT'
                end
                if size > 0 or redis.call('HEXISTS', key, name) == 1 then
                    found = found + 1
                end
                if name == 'parameterPayload' then
                    payloadBytes = payloadBytes + size
                    if payloadBytes > limits.TotalParameterLimit then
                        return nil, nil, 'LIMIT'
                    end
                end
            end
            if found ~= count then
                return nil, nil, 'STORAGE_MISMATCH'
            end
            for _, item in ipairs({{'fanoutId', control.Contract[1]}, {'rootRunId', control.Contract[2]},
                    {'snapshotId', control.Contract[4]}, {'workerName', control.Contract[5]},
                    {'contractRevision', control.Contract[6]}, {'schemaId', control.Contract[7]},
                    {'wireCodec', control.Contract[8]}, {'shardTotal', control.Contract[9]},
                    {'schedulerQualifier', control.Contract[16]}, {'protocolVersion', arguments[20]}, {'shardIndex', planned[1]}}) do
                if type(item[2]) ~= 'string' or memberField(key, item[1], #item[2]) ~= item[2] then
                    return nil, nil, failure or 'IDENTITY_MISMATCH'
                end
            end
            if type(control.PlanDigest) ~= 'string' or type(control.Batches[addBatch]) ~= 'string'
                    or memberField(key, 'shardPlanDigest', 64) ~= control.PlanDigest
                    or memberField(key, 'shardBatchDigest', 64) ~= control.Batches[addBatch] then
                return nil, nil, failure or 'INTENT_MISMATCH'
            end
            for offset, name in ipairs(rowNames) do
                local wanted = row[offset + 1]
                if type(wanted) ~= 'string' or #wanted > rowLimits[offset]
                        or numeric[offset] and not creatingCleanupInteger(wanted, 0) then
                    return nil, nil, 'STORAGE_MISMATCH'
                end
                local actual = memberField(key, name, rowLimits[offset])
                if numeric[offset] then
                    if actual ~= wanted and not (wanted == '0' and not actual) then
                        return nil, nil, failure or 'STALE'
                    end
                elseif (actual or '') ~= wanted then
                    return nil, nil, failure or 'STALE'
                end
            end
            local owner = memberField(key, 'creatingCancelIntentDigest', 64)
            if failure then
                return nil, nil, failure
            end
            local flag = owner == action[4] and '1' or '0'
            if owner and flag ~= '1' or flag == '1' and row[19] ~= action[5]
                    or ownership ~= nil and flag ~= ownership[index] then
                return nil, nil, 'INTENT_MISMATCH'
            end
            flags[index] = flag
        end
        if cursor ~= total and (flags[index] ~= '0' and flags[index] ~= '1' or not exists and flags[index] ~= '0') then
            return nil, nil, 'INTENT_MISMATCH'
        end
    end
    if physical ~= expectedPhysical or absent ~= expectedAbsent then
        return nil, nil, 'COUNT_MISMATCH'
    end
    if cursor == total then
        return {}, '', nil
    end
    for index, action in ipairs(wire[20]) do
        local first = (index - 1) * batchSize
        local size = math.min(batchSize, total - first)
        local cancelled = creatingCleanupInteger(action[7], 0)
        if action[1] ~= string.format('%.0f', index - 1) or action[2] ~= string.format('%.0f', first)
                or action[3] ~= string.format('%.0f', size) or not cancelled then
            return nil, nil, 'INTENT_MISMATCH'
        end
        local owned = 0
        for offset = 1, size do
            if flags[first + offset] == '1' then
                owned = owned + 1
            end
        end
        -- 原动作的新取消数由完整已知归属分布承担；删除前缀不会把AlreadyCancelled重新计为本批副作用。
        if owned ~= cancelled then
            return nil, nil, 'COUNT_MISMATCH'
        end
    end
    return flags, redis.sha1hex(cjson.encode(flags)), nil
end
