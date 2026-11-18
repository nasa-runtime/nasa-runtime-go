-- 业务作用：沿原全物理终态核对已删除前缀与尚存成员，消息与共享inbox始终只核对类型和寿命。
-- 参数与坐标由原完整最终证明和本批固定范围提供；这里不改变记录、索引或消费确认。

-- verifyCleanupMembers 业务作用：首写前检查整个原成员域，迟到重建、角色变化或后部损坏不能被当前游标和分类计数掩盖。
-- 参数说明：
-- - keys：原七控制键及全量shard，后续追加的inbox由主动作另行核对。
-- - arguments：原最终与严格PEEK参数，保留协议、来源和目标合同。
-- - expected：原完整终态Batch，成员历史不能从当前部分记录重建。
-- - cursor：真实已知前批已经完整删除的连续前缀长度。
-- - now：本次规范桶时刻，所有原物理完成事实不得来自未来。
-- - limits：原配置限定的单片/总参数编码长度与结果摘要长度，不读取这些业务正文。
-- 返回：全部成员与本批索引门禁成立时nil；否则固定拒绝，无删除、补索引或消息确认。
local function verifyCleanupMembers(keys, arguments, expected, cursor, now, limits)
    local total = #expected.Shards
    if cursor < 0 or cursor > total or cursor ~= math.floor(cursor) or total < 1 or total > 1024
            or type(limits.SingleParameterLimit) ~= 'number' or limits.SingleParameterLimit < 0
            or limits.SingleParameterLimit > 22369624 or limits.SingleParameterLimit ~= math.floor(limits.SingleParameterLimit)
            or type(limits.TotalParameterLimit) ~= 'number'
            or limits.TotalParameterLimit < 0 or limits.TotalParameterLimit > math.floor((2147483647 + 2) / 3) * 4 + 4096
            or limits.TotalParameterLimit ~= math.floor(limits.TotalParameterLimit)
            or type(limits.ResultSummaryLimit) ~= 'number' or limits.ResultSummaryLimit < 0
            or limits.ResultSummaryLimit > 2147483647 or limits.ResultSummaryLimit ~= math.floor(limits.ResultSummaryLimit) then
        return 'LIMIT'
    end
    local rowNames = {'seq', 'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision',
        'assignmentEpoch', 'assignmentCount', 'state', 'attempt', 'attemptToken', 'owner', 'leaseUntil',
        'inboxMessageId', 'originExecutorId', 'receiptRetryCount', 'readyWakeupCount', 'cancelRequestedAt', 'finishedAt', 'resultCode'}
    local properties = {'Seq', 'ExecutionKey', 'TargetNodeIdentity', 'TargetStartupID', 'TargetHeartbeatRevision',
        'AssignmentEpoch', 'AssignmentCount', 'State', 'Attempt', 'AttemptToken', 'Owner', 'LeaseUntil',
        'InboxMessageID', 'OriginExecutorID', 'ReceiptRetryCount', 'ReadyWakeupCount', 'CancelRequestedAt', 'FinishedAt', 'ResultCode'}
    local rowLimits = {16, 512, 257, 128, 16, 16, 16, 32, 16, 16, 386, 16, 41, 386, 16, 16, 16, 16, 32}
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
        receiptDeadlineAt = 16,
        startVisibleAt = 16,
        errorType = 4096,
        resultSummary = limits.ResultSummaryLimit,
    }
    for index, name in ipairs(rowNames) do
        allowed[name] = rowLimits[index]
    end
    local categories = {
        SUCCEEDED = true,
        FAILED = true,
        DEAD = true,
        SKIPPED = true,
        CANCELLED = true,
    }
    local counts = {
        SUCCEEDED = 0,
        FAILED = 0,
        DEAD = 0,
        SKIPPED = 0,
        CANCELLED = 0,
    }
    local used, payloadBytes, failure = 0, 0, nil

    -- memberField 业务作用：对原物理元数据逐字段先限长再读取，业务正文和损坏控制不能放大当前证明成本。
    -- 参数说明：
    -- - key：已确认类型与持久寿命的原shard。
    -- - name：固定协议字段名。
    -- - limit：该字段允许读取的原字节上限。
    -- 返回：原文本或缺席nil；超限记录LIMIT，调用方必须在首写前拒绝。
    local function memberField(key, name, limit)
        local size = redis.call('HSTRLEN', key, name)
        if size > limit or size > 4194304 - used then
            failure = 'LIMIT'
            return nil
        end
        used = used + size
        return redis.call('HGET', key, name) or nil
    end

    for index, row in ipairs(expected.Shards) do
        if row.Exists ~= true or row.Seq ~= index - 1 or row.Owner ~= '' or row.LeaseUntil ~= 0
                or type(row.FinishedAt) ~= 'number' or row.FinishedAt <= 0 or row.FinishedAt > now or not categories[row.State] then
            return 'STORAGE_MISMATCH'
        end
        counts[row.State] = counts[row.State] + 1
        local key = keys[7 + index]
        local member = arguments[1] .. ':' .. string.format('%.0f', row.Seq)
        for position = 5, 7 do
            if redis.call('ZSCORE', keys[position], member) then
                return 'INDEX_MISMATCH'
            end
        end
        local kind = redis.call('TYPE', key).ok
        if index <= cursor then
            -- 原已知前缀必须仍缺席，迟到重建不能被下一批顺带删除或当作完成历史忽略。
            if kind ~= 'none' then
                return 'INCOMPLETE'
            end
        else
            if kind ~= 'hash' then
                return kind == 'none' and 'INCOMPLETE' or 'STORAGE_MISMATCH'
            end
            if redis.call('PTTL', key) ~= -1 then
                return 'RETENTION_LIMIT'
            end
            local fieldCount = redis.call('HLEN', key)
            if fieldCount > 128 then
                return 'LIMIT'
            end
            local found = 0
            for name, limit in pairs(allowed) do
                local size = redis.call('HSTRLEN', key, name)
                if size > limit then
                    return 'LIMIT'
                end
                if size > 0 or redis.call('HEXISTS', key, name) == 1 then
                    found = found + 1
                end
                if name == 'parameterPayload' then
                    payloadBytes = payloadBytes + size
                    if payloadBytes > limits.TotalParameterLimit then
                        return 'LIMIT'
                    end
                end
            end
            -- 只识别固定协议字段，未知字段名和正文不经枚举或读取进入当前删除判断。
            if found ~= fieldCount then
                return 'STORAGE_MISMATCH'
            end
            if memberField(key, 'schedulerQualifier', 128) ~= arguments[18] then
                return failure or 'SOURCE_MISMATCH'
            end
            if memberField(key, 'protocolVersion', 16) ~= arguments[21] then
                return failure or 'PROTOCOL_MISMATCH'
            end
            for _, item in ipairs({{'fanoutId', arguments[4]}, {'rootRunId', arguments[5]}, {'workerName', arguments[9]},
                    {'contractRevision', arguments[10]}, {'schemaId', arguments[11]}, {'wireCodec', arguments[12]},
                    {'shardTotal', arguments[13]}, {'snapshotId', expected.SnapshotID}, {'shardIndex', string.format('%.0f', row.Seq)}}) do
                if memberField(key, item[1], #item[2]) ~= item[2] then
                    return failure or 'IDENTITY_MISMATCH'
                end
            end
            for offset, name in ipairs(rowNames) do
                local value, raw = row[properties[offset]], memberField(key, name, rowLimits[offset])
                if type(value) == 'number' then
                    if raw ~= string.format('%.0f', value) and not (value == 0 and not raw) then
                        return failure or 'STALE'
                    end
                elseif (raw or '') ~= (value or '') then
                    return failure or 'STALE'
                end
            end
            if failure then
                return failure
            end
        end
    end
    if counts.SUCCEEDED ~= expected.SuccessCount or counts.FAILED ~= expected.FailedCount
            or counts.DEAD ~= expected.DeadCount or counts.SKIPPED ~= expected.SkippedCount
            or counts.CANCELLED ~= expected.CancelledCount then
        return 'COUNT_MISMATCH'
    end
    return nil
end
