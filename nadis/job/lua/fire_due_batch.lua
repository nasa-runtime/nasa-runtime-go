-- 业务作用：在一个调度slot中按同一Redis时间逐项复验并提交明确的连续触发片段。
-- KEYS为schedule、visible、control，随后每项definition、run、dispatch；ARGV为项数，随后每项原十三参数加冻结登记二十五参数。
-- 返回为权威时间及每项code/message对；全局时间不合法时只返回CLOCK_MISMATCH，任何运行时错误均不回滚前序写入。
local count = tonumber(ARGV[1])
if not count or count < 1 or count > 256 or count % 1 ~= 0 or #KEYS ~= 3 + count * 3 or #ARGV ~= 1 + count * 38 then
    return {'INPUT_MISMATCH'}
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local maximum = 9007199254740991
-- 所有项共享一次权威时间；没有共同精确时刻时必须在首项副作用前拒绝整批。
if now <= 0 or now > maximum or now % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
-- fireItem业务作用：逐项复验当前声明、权威score和既有身份，拒绝项不伪造调度推进。
-- 参数说明：keys为原六键；args为单项十三参数加冻结声明；mustFuture区分历史中间项和未来尾项。
-- 返回：完整单项回执；外层保留其类别和消息，运行时错误仍可能保留前序写入。
local function fireItem(keys, args, mustFuture)
    -- 无完整当前定义时不能采用残留score，也不能给缺席任务创建新Run。
    local definitionType = redis.call('TYPE', keys[2]).ok
    if definitionType == 'none' then
        return {'STATE_MISMATCH'}
    end
    if definitionType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    -- 来源先于状态与修订裁决，另一来源的声明不能借相同任务名推进当前索引。
    if redis.call('HGET', keys[2], 'schedulerQualifier') ~= args[38] then
        return {'SOURCE_MISMATCH'}
    end
    if redis.call('HGET', keys[2], 'state') ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    local controlType = redis.call('TYPE', keys[6]).ok
    if controlType ~= 'none' and controlType ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    local namespaceState = redis.call('HGET', keys[6], 'namespaceState')
    -- 只有缺席Control采用默认开放，残缺治理证据不能使到期项获得触发资格。
    if controlType == 'hash' and namespaceState ~= 'ENABLED' and namespaceState ~= 'PAUSED' then
        return {'STORAGE_MISMATCH'}
    end
    if (namespaceState or 'ENABLED') ~= 'ENABLED' then
        return {'STATE_MISMATCH'}
    end
    if redis.call('HGET', keys[2], 'definitionRevision') ~= args[1] then
        return {'STALE'}
    end
    local expected = {
        {'jobName', args[14]},
        {'definitionDigest', args[16]},
        {'scheduleShard', args[18]},
        {'workerName', args[19]},
        {'workerKey', args[20]},
        {'trigger', args[21]},
        {'scheduleType', args[22]},
        {'cron', args[23]},
        {'zone', args[24]},
        {'intervalMs', args[25]},
        {'concurrency', args[26]},
        {'misfire', args[27]},
        {'timeoutMs', args[28]},
        {'maxAttempts', args[29]},
        {'retryDelayMs', args[30]},
        {'contractRevision', args[31]},
        {'schemaId', args[32]},
        {'wireCodecs', args[33]},
        {'fanoutReceiptTimeoutMs', args[34]},
        {'fanoutReceiptMaxRetries', args[35]},
        {'fanoutFailurePolicy', args[36]}
    }
    -- 修订相同仍须复验完整冻结语义，不能用过期Cron、间隔或路由为当前定义计算后继时刻。
    for _, field in ipairs(expected) do
        if redis.call('HGET', keys[2], field[1]) ~= field[2] then
            return {'DEFINITION_MISMATCH'}
        end
    end
    -- 首次修改前排除可预见的类型错误，避免只有Run而缺失消息或索引的中间状态。
    for index, allowed in pairs({[1] = 'zset', [3] = 'hash', [4] = 'zset', [5] = 'stream'}) do
        local current = redis.call('TYPE', keys[index]).ok
        if current ~= 'none' and current ~= allowed then
            return {'STORAGE_MISMATCH'}
        end
    end
    local score = redis.call('ZSCORE', keys[1], args[8])
    -- score是当前逻辑时刻的CAS权威；旧扫描不能覆盖已经推进的下一时刻。
    if not score or tonumber(score) ~= tonumber(args[2]) then
        return {'STALE'}
    end
    if tonumber(args[2]) > now then
        return {'NOT_DUE', nowText}
    end
    local skip = args[12] == 'SKIP'
    local fixedDelay = args[11] == 'FIXED_DELAY'
    -- 历史中间项允许后继仍已到期；未来尾项仍须复验同一权威时刻，避免提交过期计划。
    if mustFuture and (not fixedDelay or skip) and tonumber(args[3]) <= now then
        return {'NEED_RECOMPUTE', nowText}
    end
    -- 跳过只推进逻辑记录与索引，不创建Run或消息；运行时失败仍可能保留前一项写入。
    if skip then
        redis.call('HSET', keys[2], 'lastFireAt', args[2], 'nextFireAt', args[3])
        redis.call('ZADD', keys[1], args[3], args[8])
        return {'SKIPPED', nowText, args[3]}
    end
    if redis.call('EXISTS', keys[3]) == 1 then
        if redis.call('HGET', keys[3], 'schedulerQualifier') ~= args[38] then
            return {'SOURCE_MISMATCH'}
        end
        -- 采用只保留原逻辑身份，不补发消息或推进可能因先前部分写入而停留的score。
        if redis.call('HGET', keys[3], 'runId') ~= args[4]
                or redis.call('HGET', keys[3], 'jobName') ~= args[8]
                or redis.call('HGET', keys[3], 'logicalFireAt') ~= args[2]
                or redis.call('HGET', keys[3], 'triggerType') ~= args[13] then
            return {'STORAGE_MISMATCH'}
        end
        return {'ADOPTED', args[4]}
    end
    local visibility = tonumber(args[6])
    -- 同一次权威时刻用于创建与可见截止，精确域不足时必须在首次HSET前拒绝。
    if not visibility or visibility <= 0 or visibility > maximum - now then
        return {'CLOCK_MISMATCH'}
    end
    local visibleText = string.format('%.0f', now + visibility)
    -- 先写Run和消息，再建立可见性与推进调度；运行时失败可能保留前序事实，不能当作未触发。
    redis.call('HSET', keys[3],
            'schedulerQualifier', args[38],
            'runId', args[4], 'jobName', args[8], 'workerName', args[19], 'workerKey', args[20],
            'protocolVersion', args[7], 'scheduleShard', args[9],
            'definitionRevision', args[1], 'contractRevision', args[31],
            'schemaId', args[32], 'wireCodec', args[10], 'triggerType', args[13],
            'logicalFireAt', args[2], 'triggeredAt', nowText,
            'state', 'QUEUED', 'attempt', 0, 'dispatchAttempts', 0,
            'nextVisibleAt', visibleText, 'createdAt', nowText)
    local messageId = redis.call('XADD', keys[5], 'MAXLEN', '~', 100000, '*',
            'runId', args[4], 'jobName', args[8], 'workerName', args[19],
            'protocolVersion', args[7], 'definitionRevision', args[1],
            'schedulerQualifier', args[38])
    redis.call('ZADD', keys[4], visibleText, args[4])
    if fixedDelay then
        -- 固定延迟以实际完成时刻重新挂载，创建后移除schedule，不能以本次触发时刻伪造完成锚点。
        redis.call('ZREM', keys[1], args[8])
    else
        redis.call('HSET', keys[2], 'lastFireAt', args[2], 'nextFireAt', args[3])
        redis.call('ZADD', keys[1], args[3], args[8])
    end
    return {'OK', nowText, messageId}
end
local result = {nowText}
for index = 1, count do
    local keyOffset = 3 + (index - 1) * 3
    local argOffset = 2 + (index - 1) * 38
    local keys = {KEYS[1], KEYS[keyOffset + 1], KEYS[keyOffset + 2], KEYS[2], KEYS[keyOffset + 3], KEYS[3]}
    local args = {}
    for field = 1, 10 do
        args[field] = ARGV[argOffset + field - 1]
    end
    args[11] = ARGV[argOffset + 4]
    args[12] = ARGV[argOffset + 10]
    args[13] = ARGV[argOffset + 11]
    for field = 14, 38 do
        args[field] = ARGV[argOffset + field - 1]
    end
    -- 每项仍独立CAS；先前拒绝或采用不伪造score推进，后续项可能明确得到STALE。
    local reply = fireItem(keys, args, ARGV[argOffset + 12] == '1')
    result[#result + 1] = reply[1]
    result[#result + 1] = reply[1] == 'OK' and reply[3] or ''
end
return result
