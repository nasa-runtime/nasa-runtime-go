-- 业务作用：沿真实已知前批和原固定保留历史回收原物理范围，保留独立缺席责任，规范控制根始终存在，共享inbox保持原样。
-- KEYS为原7+N控制与全量shard，再追加本批inbox；ARGV为原43+2N项严格PEEK及有界控制包。
-- 首写前完成全部范围、控制见证与类型复验；先CLEANING，再删本批shard，完整批次及游标最后发布。
local creatingMaximum = 9007199254740991

-- creatingRefuse 业务作用：区分确定的首写前拒绝与可能已发生的删除，拒绝不附带部分进度。
-- 参数说明：
-- - reason：封闭的当前控制或物理证据拒绝类别。
-- 返回：两项固定拒绝，无写入。
local function creatingRefuse(reason)
    return {'REFUSED', reason}
end

-- creatingInteger 业务作用：限定控制包的规范数字域，浮点歧义或越界不能授权连续范围。
-- 参数说明：
-- - value：控制包中的数值。
-- - minimum：允许的最小值。
-- - maximum：业务与共同精度共同限定的最大值。
-- 返回：完整整数成立时true，否则false。
local function creatingInteger(value, minimum, maximum)
    return type(value) == 'number' and value >= minimum and value <= maximum and value == math.floor(value)
end

-- creatingTextInteger 业务作用：保持原纪元和游标的规范文本，不以缺席或科学记数法生成控制事实。
-- 参数说明：
-- - value：显式规范整数文本。
-- - positive：是否必须严格为正。
-- 返回：共同精确整数或nil，无写入。
local function creatingTextInteger(value, positive)
    if type(value) ~= 'string' or #value == 0 or #value > 16
            or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if not number or number > creatingMaximum or positive and number <= 0 then
        return nil
    end
    return number
end

-- creatingNow 业务作用：在当前复验与首写前分别读取精确桶时刻，时钟回退不能推进回收。
-- 参数说明: 无。
-- 返回：规范当前毫秒或nil，不延长原保留期。
local function creatingNow()
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not creatingInteger(seconds, 0, math.floor(creatingMaximum / 1000))
            or not creatingInteger(micros, 0, 999999) then
        return nil
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    if now <= 0 or now > creatingMaximum then
        return nil
    end
    return now
end

local total = tonumber(ARGV[10])
if not creatingInteger(total, 1, 1024) then
    return creatingRefuse('LIMIT')
end
local finalSize, oldSize = 29 + total * 2, 43 + total * 2
local controlIndex, wireIndex = 22 + total * 2, 28 + total * 2
if #ARGV ~= oldSize + 1 or #ARGV[oldSize + 1] > 1048576 or ARGV[finalSize + 1] ~= 'PEEK' then
    return creatingRefuse('LIMIT')
end
local decoded, spec = pcall(cjson.decode, ARGV[oldSize + 1])
local proofOK, wire = pcall(cjson.decode, ARGV[wireIndex])
local controlOK, control = pcall(cjson.decode, ARGV[controlIndex])
if not decoded or type(spec) ~= 'table' or not proofOK or type(wire) ~= 'table' or #wire ~= 20
        or type(wire[12]) ~= 'table' or #wire[12] ~= total or not controlOK or type(control) ~= 'table'
        or type(control.Shards) ~= 'table' or #control.Shards ~= total or type(control.Contract) ~= 'table'
        or #control.Contract ~= 16 or type(spec.Cleanup) ~= 'table' or type(spec.Cleanup.Confirmation) ~= 'table'
        or type(spec.Batch) ~= 'table' or type(spec.FinalRoot) ~= 'table' or type(spec.RootCandidates) ~= 'table' then
    return creatingRefuse('LIMIT')
end
local old, batch, ack = spec.Cleanup, spec.Batch, spec.Cleanup.Confirmation
if old.ShardTotal ~= total or not creatingInteger(old.BatchSize, 1, 1024)
        or not creatingInteger(old.BatchCount, 1, 1024) or old.BatchCount ~= math.floor((total - 1) / old.BatchSize) + 1
        or not creatingInteger(batch.Index, 0, old.BatchCount - 1) or batch.Start ~= batch.Index * old.BatchSize
        or batch.Count ~= math.min(old.BatchSize, total - batch.Start) or #KEYS ~= 7 + total + batch.Count
        or not creatingInteger(batch.PhysicalCount, 0, batch.Count) or not creatingInteger(batch.AbsentCount, 0, batch.Count)
        or batch.PhysicalCount + batch.AbsentCount ~= batch.Count
        or old.FinalizationKind ~= 'CREATING' or old.RootOrigin ~= 'FANOUT_CREATING' or batch.RootOrigin ~= old.RootOrigin
        or old.FanoutID ~= ARGV[1] or old.RootRunID ~= ARGV[2] or old.RootAttempt ~= tonumber(ARGV[3])
        or old.RootJobName ~= ARGV[4] or old.RootScheduleShard ~= tonumber(ARGV[5]) or old.Qualifier ~= ARGV[15]
        or old.ReconciliationIntentDigest ~= ARGV[finalSize + 2] or type(old.Keys) ~= 'table' or #old.Keys ~= 7 then
    return creatingRefuse('LIMIT')
end
for _, digest in ipairs({old.IntentDigest, batch.PlanIntentDigest, batch.CleanupIntentDigest, batch.IntentDigest}) do
    if type(digest) ~= 'string' or #digest ~= 64 or string.find(digest, '[^0-9a-f]') then
        return creatingRefuse('LIMIT')
    end
end
if batch.CleanupIntentDigest ~= old.IntentDigest or spec.FinalRoot.cleanupIntentDigest ~= batch.PlanIntentDigest then
    return creatingRefuse('INTENT_MISMATCH')
end
if (ack.Code ~= 'OK' and ack.Code ~= 'ADOPTED') or ack.RootRefusalCode ~= nil
        or not creatingInteger(ack.ReconciledAt, 1, creatingMaximum)
        or not creatingInteger(ack.RootObservedAt, 1, creatingMaximum)
        or not creatingInteger(ack.ProofWindowMillis, 1, 30000)
        or not creatingInteger(ack.ExpireAt, 1, creatingMaximum)
        or not creatingInteger(ack.RedisNow, ack.ReconciledAt, creatingMaximum)
        or type(ack.RootHandoffDigest) ~= 'string' or type(ack.EvidenceDigest) ~= 'string'
        or #ack.EvidenceDigest ~= 40 or string.find(ack.EvidenceDigest, '[^0-9a-f]') then
    return creatingRefuse('LIMIT')
end
for index = 1, 7 do
    if KEYS[index] ~= old.Keys[index] then
        return creatingRefuse('IDENTITY_MISMATCH')
    end
end
local tag = string.match(KEYS[1], '^(.*):root:[^:]+$')
if not tag or KEYS[1] ~= tag .. ':root:' .. ARGV[1] then
    return creatingRefuse('IDENTITY_MISMATCH')
end
local physical = 0
for index = 1, total do
    local planned, row = control.Shards[index], wire[12][index]
    if type(planned) ~= 'table' or #planned ~= 6 or planned[1] ~= string.format('%.0f', index - 1)
            or planned[1] ~= ARGV[22 + (index - 1) * 2] or planned[2] ~= ARGV[23 + (index - 1) * 2]
            or type(row) ~= 'table' or (row[1] ~= 'PRESENT' and row[1] ~= 'ABSENT')
            or KEYS[7 + index] ~= tag .. ':shard:' .. ARGV[1] .. ':' .. planned[1] then
        return creatingRefuse('IDENTITY_MISMATCH')
    end
    if index > batch.Start and index <= batch.Start + batch.Count then
        local inbox = KEYS[7 + total + index - batch.Start]
        if type(planned[3]) ~= 'string' or inbox ~= tag .. ':inbox:' .. planned[3] then
            return creatingRefuse('IDENTITY_MISMATCH')
        end
        if row[1] == 'PRESENT' then
            physical = physical + 1
        end
    end
end
if physical ~= batch.PhysicalCount then
    return creatingRefuse('COUNT_MISMATCH')
end
-- 分别摘要原创建控制和完整线证明，再绑定固定长度摘要，避免重复转义扩大受控材料的工作量。
local sourceProofDigest = redis.sha1hex(redis.sha1hex(ARGV[controlIndex]) .. redis.sha1hex(ARGV[wireIndex]))
local previous = spec.Previous
if previous == cjson.null then
    previous = nil
end
local same = previous ~= nil and previous.Index == batch.Index
if previous ~= nil then
    if type(previous) ~= 'table' or (previous.Code ~= 'OK' and previous.Code ~= 'ADOPTED')
            or previous.RefusalCode ~= nil or previous.PlanIntentDigest ~= batch.PlanIntentDigest
            or previous.ShardTotal ~= total or not creatingInteger(previous.Index, 0, old.BatchCount - 1)
            or not creatingInteger(previous.StartedAt, ack.ExpireAt, creatingMaximum)
            or not creatingInteger(previous.BatchCompletedAt, previous.StartedAt, creatingMaximum)
            or not creatingInteger(previous.RedisNow, previous.BatchCompletedAt, creatingMaximum)
            or previous.ExpireAt ~= ack.ExpireAt or previous.NextCursor ~= previous.Start + previous.Count
            or previous.Start ~= previous.Index * old.BatchSize
            or previous.Count ~= math.min(old.BatchSize, total - previous.Start)
            or previous.Completed ~= (previous.NextCursor == total)
            or (same and previous.BatchIntentDigest ~= batch.IntentDigest)
            or (not same and (previous.Index + 1 ~= batch.Index or previous.NextCursor ~= batch.Start or previous.Completed)) then
        return creatingRefuse('INTENT_MISMATCH')
    end
elseif batch.Index ~= 0 then
    return creatingRefuse('INCOMPLETE')
end
local knownOwnership = spec.PreviousOwnership
if knownOwnership == cjson.null then
    knownOwnership = nil
end
if previous ~= nil and not previous.Completed then
    if type(knownOwnership) ~= 'table' or #knownOwnership ~= total
            or type(spec.PreviousOwnershipDigest) ~= 'string' or #spec.PreviousOwnershipDigest ~= 40
            or redis.sha1hex(cjson.encode(knownOwnership)) ~= spec.PreviousOwnershipDigest then
        return creatingRefuse('INTENT_MISMATCH')
    end
end
local now = creatingNow()
if not now or now < ack.RedisNow or previous ~= nil and now < previous.RedisNow then
    return creatingRefuse('CLOCK_MISMATCH')
end
-- 所有共享控制键与本批inbox先限定类型和持久寿命，后续只删除规范shard，不修改消费组或消息。
for index = 1, 7 do
    local kind = redis.call('TYPE', KEYS[index]).ok
    local valid = index == 1 and kind == 'hash' or index == 3 and kind == 'stream'
        or (index == 2 or index >= 4) and (kind == 'none' or kind == 'zset')
    if not valid then
        return creatingRefuse(index == 1 and kind == 'none' and 'NOT_FOUND' or 'STORAGE_MISMATCH')
    end
    if kind ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return creatingRefuse('RETENTION_LIMIT')
    end
end
for index = 1, batch.Count do
    local inbox = KEYS[7 + total + index]
    local kind = redis.call('TYPE', inbox).ok
    if kind ~= 'none' and kind ~= 'stream' then
        return creatingRefuse('STORAGE_MISMATCH')
    end
    if kind ~= 'none' and redis.call('PTTL', inbox) ~= -1 then
        return creatingRefuse('RETENTION_LIMIT')
    end
end
if redis.call('HSTRLEN', KEYS[1], 'state') > 16 then
    return creatingRefuse('LIMIT')
end
local state = redis.call('HGET', KEYS[1], 'state')
if state ~= 'CANCELLED' and state ~= 'CLEANING' and state ~= 'CLEANED' then
    return creatingRefuse('STATE_MISMATCH')
end

-- CREATING_CLEANUP_CONTROL
-- CREATING_CLEANUP_MEMBERS

-- exactFields 业务作用：逐项核对已知控制字段，不以缺席、长度变化或另一份自洽历史代替原确认。
-- 参数说明：
-- - values：本私有计划或真实前批限定的固定字段和值。
-- 返回：全部逐字相同为true，否则false；无写入。
local function exactFields(values)
    for name, value in pairs(values) do
        if redis.call('HSTRLEN', KEYS[1], name) > #value or redis.call('HGET', KEYS[1], name) ~= value then
            return false
        end
    end
    return true
end

local fixed = {
    state = 'CLEANED',
    protocolVersion = ARGV[20],
    createDeadlineAt = ARGV[14],
    createdShardCount = wire[6],
    deliveryCursor = '0',
    successCount = wire[7],
    failedCount = wire[8],
    deadCount = wire[9],
    skippedCount = wire[10],
    cancelledCount = wire[11],
    cancelCursor = '0',
    cancelReason = ARGV[16],
    finishedAt = ARGV[finalSize + 11],
    expireAt = ARGV[finalSize + 12],
    cleanupCursor = ARGV[10],
    cancelFinalizationKind = 'CREATING',
    creatingCancelLedgerDigest = ARGV[23 + total * 2],
    creatingCancelBatchSize = ARGV[24 + total * 2],
    creatingCancelBatchCount = string.format('%.0f', #wire[20]),
    creatingCancelledAbsentCount = wire[19],
    reconciliationIntentDigest = ARGV[finalSize + 2],
    reconciliationStartedAt = string.format('%.0f', ack.ReconciledAt),
    reconciliationRootObservedAt = string.format('%.0f', ack.RootObservedAt),
    reconciliationRootHandoffDigest = ack.RootHandoffDigest,
    reconciliationProofWindowMillis = string.format('%.0f', ack.ProofWindowMillis),
    reconciledAt = string.format('%.0f', ack.ReconciledAt),
    reconciliationCompletedDigest = ack.EvidenceDigest,
    reconciliationCompletedAt = string.format('%.0f', ack.ReconciledAt),
    cleanupIntentDigest = batch.PlanIntentDigest,
    cleanupStartedAt = '0',
    cleanupCompletedAt = '0',
}
for _, item in ipairs({{'fanoutId', 1}, {'rootRunId', 2}, {'rootAttempt', 3}, {'workerName', 6},
        {'contractRevision', 7}, {'schemaId', 8}, {'wireCodec', 9}, {'shardTotal', 10},
        {'fanoutReceiptTimeoutMs', 11}, {'fanoutReceiptMaxRetries', 12}, {'failurePolicy', 13},
        {'rootJobName', 4}, {'rootScheduleShard', 5}, {'schedulerQualifier', 15}}) do
    fixed[item[1]] = ARGV[item[2]]
end
for name, value in pairs(fixed) do
    if spec.FinalRoot[name] ~= value then
        return creatingRefuse('INTENT_MISMATCH')
    end
end
local finalCount = 0
for name, value in pairs(spec.FinalRoot) do
    finalCount = finalCount + 1
    if type(name) ~= 'string' or type(value) ~= 'string' or #name > 128 or #value > 4096 then
        return creatingRefuse('LIMIT')
    end
end
if finalCount ~= 49 or not creatingTextInteger(spec.FinalRoot.cleanupAttemptToken, true) then
    return creatingRefuse('LIMIT')
end
for _, name in ipairs({'beginIntentDigest', 'rootPrepareIntentDigest', 'cleanupRuntimeDigest'}) do
    local value = spec.FinalRoot[name]
    if type(value) ~= 'string' or #value ~= 64 or string.find(value, '[^0-9a-f]') then
        return creatingRefuse('LIMIT')
    end
end
if not exactFields({
    beginIntentDigest = spec.FinalRoot.beginIntentDigest,
    rootPrepareIntentDigest = spec.FinalRoot.rootPrepareIntentDigest,
}) then
    return creatingRefuse('INTENT_MISMATCH')
end

-- finalProjection 业务作用：只在原固定控制模板中填写实际首次开始和最后完成时刻，不能重新取得保留窗口。
-- 参数说明：
-- - started：本计划实际首次清理时刻。
-- - completed：最后一批的实际完成时刻。
-- 返回：独立的49字段最终投影，无写入。
local function finalProjection(started, completed)
    local fields = {}
    for name, value in pairs(spec.FinalRoot) do
        fields[name] = value
    end
    fields.cleanupStartedAt = string.format('%.0f', started)
    fields.cleanupCompletedAt = string.format('%.0f', completed)
    return fields
end

-- projectionCells 业务作用：在首写前计算拟发布控制投影的长度和内容摘要，固定回执超限不能在删除后才暴露。
-- 参数说明：
-- - values：已由原私有计划或本批实际时刻限定的字段值。
-- 返回：独立控制摘要表，无写入。
local function projectionCells(values)
    local cells = {}
    for name, value in pairs(values) do
        cells[name] = {#value, redis.sha1hex(value)}
    end
    return cells
end

-- batchReceipt 业务作用：交付完整原范围、时刻与控制见证，调用方仍须整体解释后才能承接下一批。
-- 参数说明：
-- - code：本批实际写入或只读采用类别。
-- - started：原首次清理时刻。
-- - completed：本批真实完成时刻。
-- - current：本次规范观察时刻。
-- - digest：拟发布或已经逐项复验的完整控制摘要。
-- - lengths：对应的完整有序字段长度向量。
-- - ownership：真实首批冻结的全成员零一归属，完整结束时退出。
-- - ownershipDigest：该归属向量的规范JSON摘要，不能从当前部分记录重建。
-- 返回：固定十七项回执，不清除旧未知。
local function batchReceipt(code, started, completed, current, digest, lengths, ownership, ownershipDigest)
    local ending = batch.Start + batch.Count
    return {code, batch.PlanIntentDigest, batch.IntentDigest,
        string.format('%.0f', batch.Index), string.format('%.0f', batch.Start), string.format('%.0f', batch.Count),
        string.format('%.0f', ending), string.format('%.0f', total), string.format('%.0f', started),
        string.format('%.0f', completed), string.format('%.0f', ack.ExpireAt), string.format('%.0f', current),
        ending == total and '1' or '0', digest, lengths, ending == total and {} or ownership, ending == total and '' or ownershipDigest}
end

local knownFields = previous ~= nil and spec.PreviousRootFields or nil
local expectedDigest = previous ~= nil and spec.PreviousRootDigest or nil
if state == 'CLEANED' then
    -- 完整结束只允许最后一批沿原计划只读采用；旧批号不能跳过已完成的后续范围。
    if batch.Start + batch.Count ~= total then
        return creatingRefuse('STATE_MISMATCH')
    end
    if redis.call('HSTRLEN', KEYS[1], 'cleanupStartedAt') > 16 or redis.call('HSTRLEN', KEYS[1], 'cleanupCompletedAt') > 16 then
        return creatingRefuse('LIMIT')
    end
    local started = creatingTextInteger(redis.call('HGET', KEYS[1], 'cleanupStartedAt'), true)
    local completed = creatingTextInteger(redis.call('HGET', KEYS[1], 'cleanupCompletedAt'), true)
    if not started or not completed or started < ack.RedisNow or started < ack.ExpireAt or completed < started or completed > now
            or previous ~= nil and started ~= previous.StartedAt
            or previous ~= nil and not same and completed < previous.RedisNow
            or same and completed ~= previous.BatchCompletedAt then
        return creatingRefuse('CLOCK_MISMATCH')
    end
    local values = finalProjection(started, completed)
    if redis.call('HLEN', KEYS[1]) ~= 49 or not exactFields(values) then
        return creatingRefuse('INTENT_MISMATCH')
    end
    local cells, why = readRootControl(KEYS[1], spec.RootCandidates, same and knownFields or nil, same and expectedDigest or nil)
    if not cells then
        return creatingRefuse(why)
    end
    if redis.call('ZSCORE', KEYS[2], ARGV[1]) or redis.call('ZSCORE', KEYS[4], ARGV[1]) then
        return creatingRefuse('INDEX_MISMATCH')
    end
    local _, _, reason = verifyCreatingCleanupMembers(KEYS, ARGV, wire, control, total, now, spec, nil)
    if reason then
        return creatingRefuse(reason)
    end
    local digest, lengths, failure = controlReceipt(cells)
    if failure then
        return creatingRefuse(failure)
    end
    return batchReceipt('ADOPTED', started, completed, now, digest, lengths, {}, '')
end

local started, cells
if previous == nil then
    if state ~= 'CANCELLED' then
        return creatingRefuse('INCOMPLETE')
    end
    local oldKeys, oldArgs = {}, {}
    for index = 1, 7 + total do
        oldKeys[index] = KEYS[index]
    end
    for index = 1, oldSize do
        oldArgs[index] = ARGV[index]
    end

    -- originalPeek 业务作用：同次首写前完整复验原终态、全部物理片、最终事件、GC和已知标记，不进入旧标记发布。
    -- 参数说明: 无。
    -- 返回：原严格PEEK的完整采用或固定拒绝；旧43+2N参数独立隔离，不接收新inbox坐标。
    local function originalPeek()
        local KEYS, ARGV = oldKeys, oldArgs
        -- CREATING_CLEANUP_ORIGINAL_PEEK
    end

    local observed = originalPeek()
    if observed[1] ~= 'ADOPTED' then
        return creatingRefuse(observed[1] == 'NEED_ROOT_PROOF' and 'INCOMPLETE' or observed[1])
    end
    local wanted = {string.format('%.0f', ack.ReconciledAt), string.format('%.0f', ack.RootObservedAt),
        ack.RootHandoffDigest, string.format('%.0f', ack.ProofWindowMillis), string.format('%.0f', ack.ExpireAt)}
    for index, value in ipairs(wanted) do
        if observed[index + 1] ~= value then
            return creatingRefuse('INTENT_MISMATCH')
        end
    end
    if observed[8] ~= ack.EvidenceDigest then
        return creatingRefuse('INTENT_MISMATCH')
    end
    local observedNow = creatingTextInteger(observed[7], true)
    if not observedNow or observedNow < now then
        return creatingRefuse('CLOCK_MISMATCH')
    end
    now = observedNow
    if now < ack.ExpireAt then
        return {'NOT_DUE', string.format('%.0f', ack.ExpireAt), string.format('%.0f', now)}
    end
    -- 原最终保留投影中的历史计数和合同也必须当前相同，不能把损坏的交付游标等控制在清理时改写为旧观察。
    local retained = {}
    for name, value in pairs(spec.FinalRoot) do
        if name ~= 'state' and name ~= 'protocolVersion' and string.sub(name, 1, 7) ~= 'cleanup' then
            retained[name] = value
        end
    end
    if not exactFields(retained) then
        return creatingRefuse('INTENT_MISMATCH')
    end
    local why
    cells, why = readRootControl(KEYS[1], spec.RootCandidates, nil, nil)
    if not cells then
        return creatingRefuse(why)
    end
else
    if state ~= 'CLEANING' then
        return creatingRefuse('STATE_MISMATCH')
    end
    local why
    cells, why = readRootControl(KEYS[1], spec.RootCandidates, knownFields, expectedDigest)
    if not cells then
        return creatingRefuse(why)
    end
    if not exactFields({
        cleanupIntentDigest = batch.PlanIntentDigest,
        cleanupStartedAt = string.format('%.0f', previous.StartedAt),
        cleanupAttemptToken = spec.FinalRoot.cleanupAttemptToken,
        cleanupRuntimeDigest = spec.FinalRoot.cleanupRuntimeDigest,
        cleanupProofDigest = sourceProofDigest,
        cleanupOwnershipDigest = spec.PreviousOwnershipDigest,
        cleanupCursor = string.format('%.0f', previous.NextCursor),
        cleanupBatchIndex = string.format('%.0f', previous.Index),
        cleanupBatchStart = string.format('%.0f', previous.Start),
        cleanupBatchCount = string.format('%.0f', previous.Count),
        cleanupBatchPendingDigest = previous.BatchIntentDigest,
        cleanupBatchCompletedDigest = previous.BatchIntentDigest,
        cleanupBatchCompletedAt = string.format('%.0f', previous.BatchCompletedAt),
    }) then
        return creatingRefuse('INTENT_MISMATCH')
    end
    started = previous.StartedAt
end
if tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= ack.ExpireAt
        or tonumber(redis.call('ZSCORE', KEYS[4], ARGV[1])) ~= ack.ExpireAt then
    return creatingRefuse('INDEX_MISMATCH')
end
local cursor = same and previous.NextCursor or batch.Start
local ownership, ownershipDigest, memberFailure = verifyCreatingCleanupMembers(KEYS, ARGV, wire, control, cursor, now, spec, knownOwnership)
if memberFailure then
    return creatingRefuse(memberFailure)
end
if same then
    local digest, lengths, failure = controlReceipt(cells)
    if failure then
        return creatingRefuse(failure)
    end
    return batchReceipt('ADOPTED', started, previous.BatchCompletedAt, now, digest, lengths, ownership, ownershipDigest)
end
local publishNow = creatingNow()
if not publishNow or publishNow < now then
    return creatingRefuse('CLOCK_MISMATCH')
end
now = publishNow
started = started or now
local pending = {
    state = 'CLEANING',
    cleanupIntentDigest = batch.PlanIntentDigest,
    cleanupStartedAt = string.format('%.0f', started),
    cleanupAttemptToken = spec.FinalRoot.cleanupAttemptToken,
    cleanupRuntimeDigest = spec.FinalRoot.cleanupRuntimeDigest,
    cleanupProofDigest = sourceProofDigest,
    cleanupOwnershipDigest = ownershipDigest,
    cleanupCursor = string.format('%.0f', batch.Start),
    cleanupBatchIndex = string.format('%.0f', batch.Index),
    cleanupBatchStart = string.format('%.0f', batch.Start),
    cleanupBatchCount = string.format('%.0f', batch.Count),
    cleanupBatchPendingDigest = batch.IntentDigest,
}
local completedFields = {
    cleanupCursor = string.format('%.0f', batch.Start + batch.Count),
    cleanupBatchCompletedDigest = batch.IntentDigest,
    cleanupBatchCompletedAt = string.format('%.0f', now),
}
local ending, obsolete = batch.Start + batch.Count == total, {}
local values
if ending then
    values = finalProjection(started, now)
    for name in pairs(cells) do
        if values[name] == nil then
            obsolete[#obsolete + 1] = name
        end
    end
    for name in pairs(pending) do
        if values[name] == nil and cells[name] == nil then
            obsolete[#obsolete + 1] = name
        end
    end
    cells = projectionCells(values)
else
    for name, value in pairs(pending) do
        cells[name] = {#value, redis.sha1hex(value)}
    end
    for name, value in pairs(completedFields) do
        cells[name] = {#value, redis.sha1hex(value)}
    end
end
local digest, lengths, witnessFailure = controlReceipt(cells)
if witnessFailure then
    return creatingRefuse(witnessFailure)
end

-- storeFields 业务作用：将已经完整限界与预测的控制字段一次写入，不在写入后重新解释调用方数据。
-- 参数说明：
-- - fields：本批固定保护、完成或最终控制投影。
-- 返回：单次HSET完成；意外失败由整次命令Unknown承担，不转换为首写前拒绝。
local function storeFields(fields)
    local flat = {}
    for name, value in pairs(fields) do
        flat[#flat + 1] = name
        flat[#flat + 1] = value
    end
    redis.call('HSET', KEYS[1], unpack(flat))
end

-- 先关闭原创建和旧取消入口并留下本批未完成意图，再删除原规范物理片；任何后部异常都保留完整保护根。
storeFields(pending)
for offset = 0, batch.Count - 1 do
    if wire[12][batch.Start + offset + 1][1] == 'PRESENT' then
        redis.call('DEL', KEYS[8 + batch.Start + offset])
    end
end
if ending then
    -- 最后一批物理片已退出才释放旧载荷与恢复坐标，规范根从不删除，完整CLEANED最后一次发布。
    if #obsolete > 0 then
        redis.call('HDEL', KEYS[1], unpack(obsolete))
    end
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[4], ARGV[1])
    storeFields(values)
else
    -- 本批实际删除后才发布完整结束与下一游标，不能用提前推进的计数掩盖尚存物理片。
    storeFields(completedFields)
end
local published = readRootControl(KEYS[1], spec.RootCandidates, lengths, digest)
if not published then
    return redis.error_reply('ERR creating cleanup control publication unavailable')
end
return batchReceipt('OK', started, now, now, digest, lengths, ownership, ownershipDigest)
