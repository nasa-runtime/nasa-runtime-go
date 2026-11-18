-- 业务作用：以当前普通根证明和原Add计划创建取消的49字段完整末批栅栏建立同身份新代次，规范根始终保留完整投影。
-- KEYS为旧7+N及末批inbox，再追加固定同槽暂存；ARGV为创建取消44+2N项、新Begin20项和四项已知代次控制。
-- 仅在外层CLEANED门禁后只读复验旧栅栏；完整暂存、原子替换、watch依次发布，部分不补齐。
local maximum = 9007199254740991
-- integer 业务作用：保持新旧代次和已知观察在共同精确整数域内，歧义或舍入不能取得替换权。
-- 参数说明：
-- - text：严格为正的规范整数文本。
-- 返回：精确整数或nil；无写入。
local function integer(text)
    if type(text) ~= 'string' or #text == 0 or #text > 16 or not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end


local total = integer(ARGV[10])
if not total or total > 1024 then
    return {'LIMIT'}
end
local originalSize = 44 + total * 2
if #ARGV ~= originalSize + 24 or #KEYS < 10 or #ARGV[originalSize] > 1048576 then
    return {'LIMIT'}
end
local decoded, spec = pcall(cjson.decode, ARGV[originalSize])
if not decoded or type(spec) ~= 'table' or type(spec.Cleanup) ~= 'table'
        or type(spec.Batch) ~= 'table' or type(spec.Previous) ~= 'table'
        or type(spec.FinalRoot) ~= 'table' or type(spec.RootCandidates) ~= 'table'
        or #spec.RootCandidates < 1 or #spec.RootCandidates > 6144
        or type(spec.PreviousRootFields) ~= 'table' or #spec.PreviousRootFields ~= 49 then
    return {'LIMIT'}
end
local oldKeys, oldArgs, newArgs = {}, {}, {}
for index = 1, #KEYS - 1 do
    oldKeys[index] = KEYS[index]
end
for index = 1, originalSize do
    oldArgs[index] = ARGV[index]
end
for index = 1, 20 do
    newArgs[index] = ARGV[originalSize + index]
end
local stage = KEYS[#KEYS]
-- 已有暂存可能承载上次未决发布，不能覆盖、采用或补齐它而抹去原责任。
if stage ~= KEYS[1] .. ':reentry' or redis.call('TYPE', stage).ok ~= 'none' then
    return {'STORAGE_MISMATCH'}
end


local nextTotal = integer(newArgs[10])
local count = spec.Batch.Count
local prior = spec.Previous
-- 只有原创建取消的完整末批和已经退出的归属可以授予替换材料，不能借共同终态投影转换来源。
if not total or total > 1024 or not nextTotal or nextTotal > 1024
        or type(count) ~= 'number' or count < 1 or count > 1024 or count ~= math.floor(count)
        or #KEYS ~= 8 + total + count or spec.Cleanup.ShardTotal ~= total
        or spec.Cleanup.FinalizationKind ~= 'CREATING' or spec.Cleanup.RootOrigin ~= 'FANOUT_CREATING' or prior.Completed ~= true
        or type(spec.PreviousOwnership) ~= 'table' or next(spec.PreviousOwnership) ~= nil or spec.PreviousOwnershipDigest ~= ''
        or type(spec.Batch.PhysicalCount) ~= 'number' or type(spec.Batch.AbsentCount) ~= 'number'
        or spec.Batch.PhysicalCount < 0 or spec.Batch.AbsentCount < 0
        or spec.Batch.PhysicalCount ~= math.floor(spec.Batch.PhysicalCount) or spec.Batch.AbsentCount ~= math.floor(spec.Batch.AbsentCount)
        or spec.Batch.PhysicalCount + spec.Batch.AbsentCount ~= count
        or prior.PhysicalCount ~= spec.Batch.PhysicalCount or prior.AbsentCount ~= spec.Batch.AbsentCount
        or prior.Index ~= spec.Batch.Index or prior.NextCursor ~= total or prior.ShardTotal ~= total then
    return {'LIMIT'}
end
local cleaned, observed = integer(ARGV[originalSize + 21]), integer(ARGV[originalSize + 22])
local previous, following = integer(spec.FinalRoot.cleanupAttemptToken), integer(ARGV[originalSize + 23])
if not cleaned or not observed or observed < cleaned or not previous or not following or following <= previous
        or cleaned ~= prior.BatchCompletedAt or observed ~= prior.RedisNow
        or #ARGV[originalSize + 24] ~= 64 or string.find(ARGV[originalSize + 24], '[^0-9a-f]')
        or oldArgs[1] ~= newArgs[1] or oldArgs[2] ~= newArgs[2] or oldArgs[3] ~= newArgs[3]
        or oldArgs[4] ~= newArgs[15] or oldArgs[5] ~= newArgs[16] or oldArgs[15] ~= newArgs[17] then
    return {'INTENT_MISMATCH'}
end

-- currentTime 业务作用：在完整复验前与首写前检查精确桶时钟，旧观察或过期新截止不能授权替换。
-- 参数说明: 无。
-- 返回：规范当前毫秒或nil，不延长原新准备窗口。
local function currentTime()
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or seconds > math.floor(maximum / 1000) or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
        return nil
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    if now <= 0 or now > maximum then
        return nil
    end
    return now
end

local now, deadline = currentTime(), integer(newArgs[19])
if not now or now < observed or not deadline or deadline - now > tonumber(newArgs[14]) then
    return {'CLOCK_MISMATCH'}
end
if deadline <= now then
    return {'DEADLINE_EXPIRED'}
end
-- 规范保护根及共享控制索引必须持久且可解释，不能在替换或采用后才发现保护会自然消失。
for index = 1, 7 do
    local kind = redis.call('TYPE', KEYS[index]).ok
    local valid = index == 1 and kind == 'hash' or index == 3 and kind == 'stream'
        or (index == 2 or index >= 4) and (kind == 'none' or kind == 'zset')
    if not valid then
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
if redis.call('HSTRLEN', KEYS[1], 'state') > 16 then
    return {'LIMIT'}
end
local state = redis.call('HGET', KEYS[1], 'state')
if state == 'CREATING' then
    -- 创建阶段只接受原Begin与Add可产生的控制，旧取消、提交或能力动作残留不能借只读采用获得认可。
    local allowed = {
        beginIntentDigest = true,
        cancelledCount = true,
        contractRevision = true,
        createDeadlineAt = true,
        createTimeoutMs = true,
        createdAt = true,
        createdShardCount = true,
        deadCount = true,
        deliveryCursor = true,
        failedCount = true,
        failurePolicy = true,
        fanoutId = true,
        fanoutReceiptMaxRetries = true,
        fanoutReceiptTimeoutMs = true,
        nextWatchAt = true,
        rootAttempt = true,
        rootJobName = true,
        rootPrepareIntentDigest = true,
        rootRunId = true,
        rootScheduleShard = true,
        schedulerQualifier = true,
        schemaId = true,
        shardPlanBatchCount = true,
        shardPlanBatchSize = true,
        shardPlanDigest = true,
        shardPlanPayloadBytes = true,
        shardTotal = true,
        skippedCount = true,
        snapshotId = true,
        snapshotPayload = true,
        state = true,
        successCount = true,
        wireCodec = true,
        workerName = true,
    }
    for index = 0, nextTotal - 1 do
        allowed['shardBatch:' .. string.format('%.0f', index)] = true
    end
    local found = 0
    for name in pairs(allowed) do
        if redis.call('HEXISTS', KEYS[1], name) == 1 then
            found = found + 1
        end
    end
    if redis.call('HLEN', KEYS[1]) ~= found then
        return {'INTENT_MISMATCH'}
    end

    -- adopt 业务作用：只沿同一新Begin的完整合同和合法创建进度只读采用，不重建缺失watch或进入新建分支。
    -- 参数说明: 无。
    -- 返回：原严格Begin采用或固定拒绝；外层已经限定新根存在且无旧栅栏残留。
    local function adopt()
        local KEYS, ARGV = {oldKeys[1], oldKeys[2]}, newArgs
        -- CREATING_REENTRY_NORMAL_BEGIN
    end

    return adopt()
end
-- 只有真实完整CLEANED允许进入旧创建取消只读采用，CANCELLED或CLEANING绝不能调用可能删除记录的旧分支。
if state ~= 'CLEANED' then
    return {'STATE_MISMATCH'}
end
if redis.call('HSTRLEN', KEYS[1], 'cleanupCompletedAt') > 16 or redis.call('HGET', KEYS[1], 'cleanupCompletedAt') ~= ARGV[originalSize + 21] then
    return {'INTENT_MISMATCH'}
end

-- verifyCleaned 业务作用：沿真实同一最终批复验完整49栅栏、已知根摘要与长度、全部原成员和索引缺席，保持严格只读。
-- 参数说明: 无。
-- 返回：完整十七项ADOPTED或固定拒绝；外层CLEANED门禁保证不能进入原GC写入路径。
local function verifyCleaned()
    local KEYS, ARGV = oldKeys, oldArgs
    -- CREATING_REENTRY_CLEANED_READER
end

local known = verifyCleaned()
if type(known) ~= 'table' or known[1] ~= 'ADOPTED' then
    local reason = type(known) == 'table' and known[2] or nil
    if reason == 'CLOCK_MISMATCH' or reason == 'LIMIT' or reason == 'RETENTION_LIMIT' then
        return {reason}
    end
    return {'INTENT_MISMATCH'}
end
local wanted = {
    spec.Batch.PlanIntentDigest,
    spec.Batch.IntentDigest,
    string.format('%.0f', prior.Index),
    string.format('%.0f', prior.Start),
    string.format('%.0f', prior.Count),
    string.format('%.0f', prior.NextCursor),
    string.format('%.0f', total),
    string.format('%.0f', prior.StartedAt),
    ARGV[originalSize + 21],
    string.format('%.0f', prior.ExpireAt),
}
-- 原完整回执、49字段内容见证和空归属必须共同成立，任何前缀或部分控制都不能开放新代次。
if #known ~= 17 or known[13] ~= '1' or known[14] ~= spec.PreviousRootDigest
        or type(known[15]) ~= 'table' or #known[15] ~= 49
        or type(known[16]) ~= 'table' or next(known[16]) ~= nil or known[17] ~= '' then
    return {'INTENT_MISMATCH'}
end
for index, value in ipairs(wanted) do
    if known[index + 1] ~= value then
        return {'INTENT_MISMATCH'}
    end
end
for index, pair in ipairs(known[15]) do
    local expected = spec.PreviousRootFields[index]
    if type(pair) ~= 'table' or #pair ~= 2 or type(expected) ~= 'table' or #expected ~= 2
            or pair[1] ~= expected[1] or pair[2] ~= expected[2] then
        return {'INTENT_MISMATCH'}
    end
end
local readNow = integer(known[12])
if not readNow or readNow < observed or readNow < now then
    return {'CLOCK_MISMATCH'}
end
local publishNow = currentTime()
if not publishNow or publishNow < readNow then
    return {'CLOCK_MISMATCH'}
end
if publishNow >= deadline then
    return {'DEADLINE_EXPIRED'}
end
now = publishNow
-- 先在固定同槽坐标形成完整新合同，再原子替换旧栅栏；任何异常都保留规范根或完整暂存，不产生DEL空窗。
redis.call('HSET', stage,
    'fanoutId', newArgs[1], 'rootRunId', newArgs[2], 'rootAttempt', newArgs[3],
    'snapshotId', newArgs[4], 'snapshotPayload', newArgs[5], 'workerName', newArgs[6],
    'contractRevision', newArgs[7], 'schemaId', newArgs[8], 'wireCodec', newArgs[9], 'shardTotal', newArgs[10],
    'fanoutReceiptTimeoutMs', newArgs[11], 'fanoutReceiptMaxRetries', newArgs[12], 'failurePolicy', newArgs[13],
    'createTimeoutMs', newArgs[14], 'rootJobName', newArgs[15], 'rootScheduleShard', newArgs[16],
    'schedulerQualifier', newArgs[17], 'beginIntentDigest', newArgs[18], 'rootPrepareIntentDigest', newArgs[20],
    'state', 'CREATING', 'createdAt', string.format('%.0f', now), 'createDeadlineAt', newArgs[19], 'nextWatchAt', newArgs[19],
    'createdShardCount', '0', 'deliveryCursor', '0', 'successCount', '0', 'failedCount', '0',
    'deadCount', '0', 'skippedCount', '0', 'cancelledCount', '0')
redis.call('RENAME', stage, KEYS[1])
-- 规范根完整发布之后才开放watch；此处失败保留新根和Unknown，不伪装已完成或自动补索引。
redis.call('ZADD', KEYS[2], newArgs[19], newArgs[1])
return {'OK', string.format('%.0f', now), newArgs[19]}
