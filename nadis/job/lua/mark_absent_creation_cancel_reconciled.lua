-- 业务作用：在真实普通根完成观察及完整整桶缺席终态内标记对账，完成标记最后发布，后续采用保留首次历史。
-- KEYS沿原最终7+N键；ARGV前28项沿原最终合同，随后为阶段、原请求/普通动作、普通已知历史、当前证明、预算及原最终确认。
-- PEEK只读返回NEED_ROOT_PROOF或完整ADOPTED；APPLY只在无既有标记时首写，不补齐部分对账，不重设保留期或清除旧未知。
local maximum = 9007199254740991

-- integer 业务作用：限定持久时刻、原计数及证明预算，歧义数字不能改变对账边界。
-- 参数说明：
-- - text：有界原参数或持久文本。
-- - positive：是否必须严格大于零。
-- 返回：规范共同精确整数；非法返回nil，调用方拒绝后续发布。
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

local total, retention = integer(ARGV[10], true), integer(ARGV[24], true)
local protected, observed = integer(ARGV[25], true), integer(ARGV[26], true)
local knownRoot, rootExpiry, processed = integer(ARGV[32], true), integer(ARGV[33], true), integer(ARGV[34], false)
local window, drift = integer(ARGV[37], true), integer(ARGV[38], false)
local finished, expiry, finalNow = integer(ARGV[39], true), integer(ARGV[40], true), integer(ARGV[42], true)
if #ARGV ~= 42 or not total or total > 1024 or #KEYS ~= 7 + total or not retention
        or not protected or not observed or observed < protected or not integer(ARGV[27], true) or not integer(ARGV[28], true)
        or (ARGV[29] ~= 'PEEK' and ARGV[29] ~= 'APPLY')
        or #ARGV[5] > 4194304 or #ARGV[21] < 1 or #ARGV[21] > 4096
        or not knownRoot or not rootExpiry or rootExpiry <= knownRoot or not processed or processed > 100
        or not window or window > 30000 or not drift or drift > maximum - window or not finished or finished < observed or not expiry
        or retention > maximum - finished or expiry ~= finished + retention or not finalNow or finalNow < finished then
    return {'LIMIT'}
end
for _, index in ipairs({23, 30, 31}) do
    if #ARGV[index] ~= 64 or string.find(ARGV[index], '[^0-9a-f]') then
        return {'LIMIT'}
    end
end
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
    return {'NOT_FOUND'}
end
-- 标记后的watch和GC仍是持久控制入口，任何类型或寿命缺损都不能通过重复调用补齐。
for index = 1, 7 do
    local actual = redis.call('TYPE', KEYS[index]).ok
    local valid = index == 1 and actual == 'hash'
        or index == 2 and actual == 'zset'
        or index == 3 and actual == 'stream'
        or index == 4 and actual == 'zset'
        or index >= 5 and (actual == 'none' or actual == 'zset')
    if not valid then
        return {'STORAGE_MISMATCH'}
    end
    if actual ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local used, failure = 0, nil

-- field 业务作用：只读取原桶合同和固定对账材料，累计4MiB预算限制异常字段的原子读取成本。
-- 参数说明：
-- - name：固定合同、最终或对账字段。
-- - limit：当前字段允许的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不继续发布。
local function field(name, limit)
    local size = redis.call('HSTRLEN', KEYS[1], name)
    if size > limit or size > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + size
    return redis.call('HGET', KEYS[1], name) or nil
end

-- clock 业务作用：限定当前桶时刻的共同精度，回退不能重设标记或把过旧普通证明当作当前依据。
-- 参数说明: 无。
-- 返回：规范正纪元毫秒；非法返回nil，不产生副作用。
local function clock()
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros)
            or seconds > math.floor(maximum / 1000) then
        return nil
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    if now <= 0 or now > maximum then
        return nil
    end
    return now
end

local now = clock()
if not now or now < finalNow then
    return {'CLOCK_MISMATCH'}
end
local contract = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
local expected = {
    protocolVersion = ARGV[28],
    beginIntentDigest = ARGV[18],
    rootPrepareIntentDigest = ARGV[20],
    state = 'CANCELLED',
    createDeadlineAt = ARGV[19],
    createdShardCount = '0',
    deliveryCursor = '0',
    successCount = '0',
    failedCount = '0',
    deadCount = '0',
    skippedCount = '0',
    cancelledCount = '0',
    cancelCursor = '0',
    cancelReason = ARGV[21],
    cancelIntentDigest = ARGV[22],
    absentCreationCancelIntentDigest = ARGV[22],
    createdAt = ARGV[25],
    cancelProtectedAt = ARGV[25],
    nextWatchAt = ARGV[25],
    absentCreationCancelCompletedAt = ARGV[25],
    absentCreationCancelCompletedDigest = ARGV[22],
    cancelFinalizationKind = 'ABSENT_CREATION',
    cancelFinalizationIntentDigest = ARGV[23],
    cancelFinalizationStartedAt = ARGV[39],
    cancelFinalizationCompletedDigest = ARGV[23],
    cancelFinalizationCompletedAt = ARGV[39],
    cancelFinalizationEventId = ARGV[41],
    finishedAt = ARGV[39],
    expireAt = ARGV[40],
    absentCreationCancelledCount = ARGV[10],
}
for index, name in ipairs(contract) do
    expected[name] = ARGV[index]
end
-- 完整原47字段必须保持实际取得的最终历史，另一份自洽的事件、时刻或缺席屏障不能代替原确认。
local baseCount = 0
for name, value in pairs(expected) do
    baseCount = baseCount + 1
    if field(name, #value) ~= value then
        if failure then
            return {failure}
        end
        if name == 'schedulerQualifier' then
            return {'SOURCE_MISMATCH'}
        end
        if name == 'protocolVersion' then
            return {'PROTOCOL_MISMATCH'}
        end
        return {'INTENT_MISMATCH'}
    end
end
-- 完整已标记也保持原全量缺席，迟到物理片或自己的恢复坐标不能被对账状态掩盖。
for index = 1, total do
    if redis.call('TYPE', KEYS[7 + index]).ok ~= 'none' then
        return {'INCOMPLETE'}
    end
    local member = ARGV[1] .. ':' .. string.format('%.0f', index - 1)
    for position = 5, 7 do
        if redis.call('ZSCORE', KEYS[position], member) then
            return {'INDEX_MISMATCH'}
        end
    end
end
if tonumber(redis.call('ZSCORE', KEYS[4], ARGV[1])) ~= expiry then
    return {'STORAGE_MISMATCH'}
end
local left, right = string.match(ARGV[41], '^([0-9]+)%-([0-9]+)$')
for _, part in ipairs({left or '', right or ''}) do
    if part == '' or #part > 20 or (#part > 1 and string.sub(part, 1, 1) == '0')
            or (#part == 20 and part > '18446744073709551615') then
        return {'STORAGE_MISMATCH'}
    end
end
if ARGV[41] == '0-0' then
    return {'STORAGE_MISMATCH'}
end
local entries = redis.call('XRANGE', KEYS[3], ARGV[41], ARGV[41], 'COUNT', 1)
local event = {'event', 'FANOUT_COMPLETED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[2],
    'state', 'CANCELLED', 'cancelReason', ARGV[21], 'cancelFinalizationIntentDigest', ARGV[23],
    'cancelFinalizationKind', 'ABSENT_CREATION', 'cancelledCount', '0',
    'absentRegisteredCount', ARGV[10], 'absentCreationCancelIntentDigest', ARGV[22]}
if #entries ~= 1 or entries[1][1] ~= ARGV[41] or #entries[1][2] ~= #event then
    return {'STORAGE_MISMATCH'}
end
for index, value in ipairs(event) do
    if entries[1][2][index] ~= value then
        return {'STORAGE_MISMATCH'}
    end
end
local names = {'reconciliationIntentDigest', 'reconciliationStartedAt', 'reconciliationRootObservedAt',
    'reconciliationRootHandoffDigest', 'reconciliationProofWindowMillis', 'reconciledAt',
    'reconciliationCompletedDigest', 'reconciliationCompletedAt'}
local values, present = {}, 0
for index, name in ipairs(names) do
    local limit = index == 1 and 64 or ((index == 4 or index == 7) and 40 or 16)
    values[index] = field(name, limit)
    if values[index] ~= nil then
        present = present + 1
    end
end
if failure then
    return {failure}
end

-- evidenceDigest 业务作用：绑定原对账请求、普通完成动作及本次保存的证明和时刻，部分或不一致标记不能被采用。
-- 参数说明：
-- - at：首次标记的桶时刻。
-- - rootAt：首次实际普通根观察时刻。
-- - handoff：该次普通根保存的交接见证摘要，原无交接时为空。
-- - budget：首次跨槽证明的原剩余预算。
-- 返回：固定有界材料的SHA1摘要，不读取Redis或取得新的证明窗口。
local function evidenceDigest(at, rootAt, handoff, budget)
    return redis.sha1hex(cjson.encode({ARGV[30], ARGV[31], ARGV[23], ARGV[39], ARGV[40], ARGV[41], at, rootAt, handoff, budget}))
end

-- validProof 业务作用：复验普通根观察的原有效窗口和跨槽时钟边界，首次或历史采用都不能重新取得预算。
-- 参数说明：
-- - at：桶首次标记时刻。
-- - rootAt：同次实际普通根只读观察时刻。
-- - handoff：普通根实际见证摘要。
-- - budget：首次调用剩余预算，不由采用时刻重设。
-- 返回：完整原证明时序成立时true；否则拒绝，不读取已合法过期的普通Run。
local function validProof(at, rootAt, handoff, budget)
    if not at or not rootAt or rootAt < knownRoot or rootAt >= rootExpiry or not budget or budget > 30000
            or type(handoff) ~= 'string' or (processed == 0 and handoff ~= '')
            or (processed > 0 and (#handoff ~= 40 or string.find(handoff, '[^0-9a-f]')))
            or (rootAt > at and rootAt - at > drift)
            or (at > rootAt and at - rootAt > drift + budget) then
        return false
    end
    return true
end

if present > 0 then
    -- 完整标记是独立持久阶段；所有原桶后置、首次证据、结束摘要和已移动watch共同成立才只读采用。
    if present ~= #names or values[1] ~= ARGV[30] or redis.call('HLEN', KEYS[1]) ~= baseCount + #names then
        return {'INTENT_MISMATCH'}
    end
    local at, rootAt, budget = integer(values[2], true), integer(values[3], true), integer(values[5], true)
    if not at or at < finalNow or at > now or values[6] ~= values[2] or values[8] ~= values[2]
            or not validProof(at, rootAt, values[4], budget) then
        return {'CLOCK_MISMATCH'}
    end
    if values[7] ~= evidenceDigest(values[2], values[3], values[4], values[5])
            or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= expiry then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', values[2], values[3], values[4], values[5], ARGV[40], string.format('%.0f', now), values[7]}
end
-- 还未开始标记时必须仍是原完整最终阶段；异常watch或额外字段不能被首写暗中补齐。
if redis.call('HLEN', KEYS[1]) ~= baseCount or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= protected then
    return {'STORAGE_MISMATCH'}
end
if ARGV[29] == 'PEEK' then
    return {'NEED_ROOT_PROOF'}
end
local rootAt = integer(ARGV[35], true)
now = clock()
if not now or now < finalNow or not validProof(now, rootAt, ARGV[36], window) then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
-- 普通根当前证明及整个桶后置先成立；意图先于reconciled和watch，后部异常保留未完成责任而不自动补写。
redis.call('HSET', KEYS[1], names[1], ARGV[30], names[2], nowText, names[3], ARGV[35], names[4], ARGV[36], names[5], ARGV[37])
redis.call('HSET', KEYS[1], 'reconciledAt', nowText)
redis.call('ZADD', KEYS[2], ARGV[40], ARGV[1])
-- 完整结束摘要最后发布；GC必须另行复验此阶段与原保留期，reconciled单字段不能开放清理。
local digest = evidenceDigest(nowText, ARGV[35], ARGV[36], ARGV[37])
redis.call('HSET', KEYS[1], names[7], digest, names[8], nowText)
return {'OK', nowText, ARGV[35], ARGV[36], ARGV[37], ARGV[40], nowText, digest}
