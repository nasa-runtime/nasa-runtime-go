-- 业务作用：在完整独立缺席取消的原固定保留期到达后回收桶载荷，保留阻止原创建链借根缺席重新发布的控制根。
-- KEYS沿原7+N控制与成员坐标；ARGV前42项是严格PEEK，后十项是原清理意图、完整确认、token和运行合同。
-- 首先发布CLEANING保护，释放不再需要的原材料和本批watch/GC，最后发布CLEANED；部分阶段不补齐，不删除根或共享inbox。
local maximum = 9007199254740991
local originalArgs = ARGV

-- integer 业务作用：限定持久时刻与原token的共同精度，歧义数字不能授予回收或重新创建权。
-- 参数说明：
-- - text：有界规范整数文本。
-- - positive：是否必须严格为正。
-- 返回：共同精确整数或nil；失败不写入。
local function integer(text, positive)
    if type(text) ~= 'string' or #text > 16 or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (positive and value <= 0) then
        return nil
    end
    return value
end

-- refuse 业务作用：保持当前桶固定拒绝的来源，不能以拒绝前缀交付回收确认。
-- 参数说明：
-- - code：封闭的当前材料拒绝类别。
-- 返回：两项固定拒绝，不产生副作用。
local function refuse(code)
    return {'REFUSED', code}
end

local total = integer(originalArgs[10], true)
local knownNow, reconciled = integer(originalArgs[44], true), integer(originalArgs[45], true)
local rootAt, budget = integer(originalArgs[46], true), integer(originalArgs[48], true)
local expiry, token = integer(originalArgs[49], true), integer(originalArgs[51], true)
if #originalArgs ~= 52 or not total or total > 1024 or #KEYS ~= 7 + total
        or originalArgs[29] ~= 'PEEK' or not knownNow or not reconciled or knownNow < reconciled
        or not rootAt or not budget or budget > 30000 or not expiry or originalArgs[49] ~= originalArgs[40] or not token then
    return refuse('LIMIT')
end
for _, index in ipairs({43, 52}) do
    if #originalArgs[index] ~= 64 or string.find(originalArgs[index], '[^0-9a-f]') then
        return refuse('LIMIT')
    end
end
if #originalArgs[50] ~= 40 or string.find(originalArgs[50], '[^0-9a-f]') then
    return refuse('LIMIT')
end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
    return refuse('NOT_FOUND')
end
if kind ~= 'hash' then
    return refuse('STORAGE_MISMATCH')
end
if redis.call('HSTRLEN', KEYS[1], 'state') > 16 then
    return refuse('LIMIT')
end
local state = redis.call('HGET', KEYS[1], 'state')
-- 未完成的保护仍阻止旧写，不能用另一次调用补齐或抹去可能已经释放的数据责任。
if state == 'CLEANING' then
    return refuse('INCOMPLETE')
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros)
        or seconds > math.floor(maximum / 1000) then
    return refuse('CLOCK_MISMATCH')
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or now < knownNow then
    return refuse('CLOCK_MISMATCH')
end
local started
if state == 'CLEANED' then
    if redis.call('HSTRLEN', KEYS[1], 'cleanupStartedAt') > 16 then
        return refuse('LIMIT')
    end
    started = integer(redis.call('HGET', KEYS[1], 'cleanupStartedAt'), true)
    if not started or started < knownNow or started < expiry or started > now then
        return refuse('CLOCK_MISMATCH')
    end
else
    local ARGV = {}
    for index = 1, 42 do
        ARGV[index] = originalArgs[index]
    end

    -- observe 业务作用：在同次桶动作首写之前完整复验原终态、所有独立缺席、最终事件、GC与持久标记。
    -- 参数说明: 无。
    -- 返回：严格PEEK的完整ADOPTED或固定拒绝，不取得新普通根证明或进入标记发布。
    local function observe()
        -- ABSENT_CREATION_CLEANUP_CURRENT_READER
    end

    local observed = observe()
    if observed[1] ~= 'ADOPTED' then
        if observed[1] == 'NEED_ROOT_PROOF' then
            return refuse('INCOMPLETE')
        end
        return refuse(observed[1])
    end
    local expected = {originalArgs[45], originalArgs[46], originalArgs[47], originalArgs[48], originalArgs[49]}
    for index, value in ipairs(expected) do
        if observed[index + 1] ~= value then
            return refuse('INTENT_MISMATCH')
        end
    end
    if observed[8] ~= originalArgs[50] then
        return refuse('INTENT_MISMATCH')
    end
    now = integer(observed[7], true)
    if not now or now < knownNow then
        return refuse('CLOCK_MISMATCH')
    end
    if now < expiry then
        return {'NOT_DUE', originalArgs[49], string.format('%.0f', now)}
    end
    started = now
end

local startText = string.format('%.0f', started)
local expected = {
    state = 'CLEANED',
    protocolVersion = originalArgs[28],
    beginIntentDigest = originalArgs[18],
    rootPrepareIntentDigest = originalArgs[20],
    createDeadlineAt = originalArgs[19],
    createdShardCount = '0',
    deliveryCursor = '0',
    successCount = '0',
    failedCount = '0',
    deadCount = '0',
    skippedCount = '0',
    cancelledCount = '0',
    cancelCursor = '0',
    cancelReason = originalArgs[21],
    finishedAt = originalArgs[39],
    expireAt = originalArgs[49],
    cleanupCursor = originalArgs[10],
    reconciliationIntentDigest = originalArgs[30],
    reconciliationStartedAt = originalArgs[45],
    reconciliationRootObservedAt = originalArgs[46],
    reconciliationRootHandoffDigest = originalArgs[47],
    reconciliationProofWindowMillis = originalArgs[48],
    reconciledAt = originalArgs[45],
    reconciliationCompletedDigest = originalArgs[50],
    reconciliationCompletedAt = originalArgs[45],
    cleanupIntentDigest = originalArgs[43],
    cleanupStartedAt = startText,
    cleanupCompletedAt = startText,
    cleanupAttemptToken = originalArgs[51],
    cleanupRuntimeDigest = originalArgs[52],
}
local contract = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
for index, name in ipairs(contract) do
    if index ~= 4 and index ~= 5 and index ~= 14 then
        expected[name] = originalArgs[index]
    end
end

if state == 'CLEANED' then
    local count = 0
    for name, value in pairs(expected) do
        count = count + 1
        if redis.call('HSTRLEN', KEYS[1], name) > #value then
            return refuse('LIMIT')
        end
        if redis.call('HGET', KEYS[1], name) ~= value then
            return refuse('INTENT_MISMATCH')
        end
    end
    if redis.call('HLEN', KEYS[1]) ~= count then
        return refuse('INTENT_MISMATCH')
    end
    -- 完整回收不再占用本批watch和GC，但共享控制键及其它批次必须继续保持原类型和持久寿命。
    for index = 1, 7 do
        local actual = redis.call('TYPE', KEYS[index]).ok
        local valid = index == 1 and actual == 'hash'
            or index == 3 and actual == 'stream'
            or (index == 2 or index >= 4) and (actual == 'none' or actual == 'zset')
        if not valid then
            return refuse('STORAGE_MISMATCH')
        end
        if actual ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
            return refuse('RETENTION_LIMIT')
        end
    end
    if redis.call('ZSCORE', KEYS[2], originalArgs[1]) or redis.call('ZSCORE', KEYS[4], originalArgs[1]) then
        return refuse('INDEX_MISMATCH')
    end
    for index = 1, total do
        if redis.call('TYPE', KEYS[7 + index]).ok ~= 'none' then
            return refuse('INCOMPLETE')
        end
        local member = originalArgs[1] .. ':' .. string.format('%.0f', index - 1)
        for position = 5, 7 do
            if redis.call('ZSCORE', KEYS[position], member) then
                return refuse('INDEX_MISMATCH')
            end
        end
    end
    return {'ADOPTED', startText, originalArgs[49], string.format('%.0f', now), originalArgs[10], originalArgs[43]}
end

local nowText = string.format('%.0f', now)
-- 先关闭所有旧创建、标记与回收入口，再释放载荷；根始终存在，延迟命令不能在删除空窗中重建CREATING。
redis.call('HSET', KEYS[1], 'state', 'CLEANING', 'cleanupIntentDigest', originalArgs[43],
    'cleanupStartedAt', nowText, 'cleanupAttemptToken', originalArgs[51], 'cleanupRuntimeDigest', originalArgs[52])
local obsolete = {}
-- 原严格PEEK已限定根恰有55个固定字段，保护首写仅增加四项，因此枚举成本与释放字段集合均有界。
for _, name in ipairs(redis.call('HKEYS', KEYS[1])) do
    if expected[name] == nil then
        obsolete[#obsolete + 1] = name
    end
end
if #obsolete > 0 then
    redis.call('HDEL', KEYS[1], unpack(obsolete))
end
redis.call('HSET', KEYS[1], 'cleanupCursor', originalArgs[10])
redis.call('ZREM', KEYS[2], originalArgs[1])
redis.call('ZREM', KEYS[4], originalArgs[1])
-- 全部原缺席已复验且原材料与本批恢复坐标已退出，最后同时发布完成标记与CLEANED，不把部分释放当作完成。
redis.call('HSET', KEYS[1], 'cleanupCompletedAt', nowText, 'state', 'CLEANED')
return {'OK', nowText, originalArgs[49], nowText, originalArgs[10], originalArgs[43]}
