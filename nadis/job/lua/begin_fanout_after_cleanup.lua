-- 业务作用：以当前普通根证明对应的新意图替换已完整回收的旧代次，规范控制根始终保留完整投影。
-- KEYS为旧7+N控制坐标及最后一个固定暂存键；ARGV为旧52项、正常Begin20项、已知GC完成/观察时刻、新token及重入摘要。
-- 暂存、原子替换、watch依次发布；任何部分结果均不自动补齐，命令异常由调用者保留Unknown。
local maximum = 9007199254740991
if #ARGV ~= 76 or #KEYS < 9 then
    return {'LIMIT'}
end
local oldKeys, oldArgs, newArgs = {}, {}, {}
for index = 1, #KEYS - 1 do
    oldKeys[index] = KEYS[index]
end
for index = 1, 52 do
    oldArgs[index] = ARGV[index]
end
for index = 1, 20 do
    newArgs[index] = ARGV[52 + index]
end
local stage = KEYS[#KEYS]
if stage ~= KEYS[1] .. ':reentry' or redis.call('TYPE', stage).ok ~= 'none' then
    return {'STORAGE_MISMATCH'}
end

-- integer 业务作用：保持新旧代次与已知观察在共同精确整数域内，不能借浮点舍入取得替换权。
-- 参数说明：
-- - text：必须严格为正的规范整数文本。
-- 返回：精确整数或nil；失败无写入。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local total, nextTotal = integer(oldArgs[10]), integer(newArgs[10])
if not total or total > 1024 or not nextTotal or nextTotal > 1024 or #KEYS ~= 8 + total then
    return {'LIMIT'}
end
local cleaned, observed = integer(ARGV[73]), integer(ARGV[74])
local previous, following = integer(oldArgs[51]), integer(ARGV[75])
if not cleaned or not observed or observed < cleaned or not previous or not following or following <= previous
        or #ARGV[76] ~= 64 or string.find(ARGV[76], '[^0-9a-f]')
        or oldArgs[1] ~= newArgs[1] or oldArgs[2] ~= newArgs[2] or oldArgs[3] ~= newArgs[3]
        or oldArgs[15] ~= newArgs[15] or oldArgs[16] ~= newArgs[16] or oldArgs[17] ~= newArgs[17] then
    return {'INTENT_MISMATCH'}
end
-- currentTime 业务作用：在复验前与首写前分别检查当前精确时钟，完整成员检查不能消耗后继续沿过期截止发布。
-- 参数说明: 无。
-- 返回：规范当前毫秒；无效时刻为nil，调用者不得写入。
local function currentTime()
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or seconds > math.floor(maximum / 1000) or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
        return nil
    end
    local value = seconds * 1000 + math.floor(micros / 1000)
    if value <= 0 or value > maximum then
        return nil
    end
    return value
end

local now, deadline = currentTime(), integer(newArgs[19])
if not now or now < observed or not deadline or deadline - now > tonumber(newArgs[14]) then
    return {'CLOCK_MISMATCH'}
end
-- 新准备可以早于旧GC完成，执行只沿其原截止；历史GC观察不得在当前时钟回退后继续充当权威。
if deadline <= now then
    return {'DEADLINE_EXPIRED'}
end
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then
    return {'STORAGE_MISMATCH'}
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

    local KEYS, ARGV = {oldKeys[1], oldKeys[2]}, newArgs

    -- adopt 业务作用：只采用完整同意图的新创建根，保持正常Begin原有合同、进度和watch门禁。
    -- 参数说明: 无。
    -- 返回：原Begin只读采用或固定拒绝；外层已限定根存在且为CREATING，不能进入新建分支。
    local function adopt()
        -- FANOUT_REENTRY_NORMAL_BEGIN
    end

    return adopt()
end
-- 只有真实完整CLEANED允许替换；未完成回收、旧终态及陌生状态不能自动推进或被新token覆盖。
if state ~= 'CLEANED' then
    return {'STATE_MISMATCH'}
end
if redis.call('HGET', KEYS[1], 'cleanupCompletedAt') ~= ARGV[73] then
    return {'INTENT_MISMATCH'}
end

-- verifyCleaned 业务作用：复用原严格回收采用的全部44字段、类型、持久寿命、所有成员及索引缺席门禁。
-- 参数说明: 无。
-- 返回：只读完整ADOPTED或原固定拒绝；外层仅允许CLEANED，不能进入回收首写分支。
local function verifyCleaned()
    local KEYS, ARGV = oldKeys, oldArgs
    -- FANOUT_REENTRY_CLEANED_READER
end

local known = verifyCleaned()
if known[1] ~= 'ADOPTED' then
    local reason = known[2]
    if reason == 'CLOCK_MISMATCH' or reason == 'LIMIT' or reason == 'RETENTION_LIMIT' then
        return {reason}
    end
    return {'INTENT_MISMATCH'}
end
if known[2] ~= ARGV[73] or not integer(known[4]) or integer(known[4]) < observed then
    return {'CLOCK_MISMATCH'}
end
local publishNow = currentTime()
if not publishNow or publishNow < now or publishNow < integer(known[4]) then
    return {'CLOCK_MISMATCH'}
end
if publishNow >= deadline then
    return {'DEADLINE_EXPIRED'}
end
now = publishNow
-- 全部可预测门禁先于暂存首写。完整新根先在固定同槽坐标形成，RENAME原子替换期间旧规范根从不缺席。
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
