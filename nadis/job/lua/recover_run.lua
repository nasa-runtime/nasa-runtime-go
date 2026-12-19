-- 固定延迟的补跑保留 MISFIRE 身份，派发时同样移除了调度成员。终态须按同修订且仍启用的
-- FIXED_DELAY 定义重挂后继，手工触发和其它调度类型的补跑均不能改写该锚点。
-- 业务作用：仅在原来源及当前冻结策略内恢复已到期的普通Run，撤旧owner后推进共同重试、终态及有界串行交接。
-- KEYS前九项和ARGV前十项沿普通恢复合同；额外键为fences，后九参数为来源、协议、当前定义修订/摘要、重试基数、调度类型、间隔、分片及触发角色。
-- 返回STALE、{NOT_DUE,leaseUntil}、固定单项拒绝或{OK,nextState,redisNow,wakeDelayMs}；不执行Handler或停止远端业务。
local maxInteger = 9007199254740991
local failure

-- text 业务作用：在撤权之前只读取有界控制字段，不让载荷或异常元数据放大恢复原子段。
-- 参数说明：
-- - key：同槽控制HASH。
-- - field：固定控制字段或任务槽字段。
-- - limit：字段最大字节数。
-- 返回：文本或缺席nil；超限记录LIMIT，不读取超量正文或继续副作用。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, field) or nil
end

-- number 业务作用：只让规范共同精确整数参与恢复资格、策略和调度时刻裁决。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - field：固定数字字段或任务fence。
-- - absent：允许缺席时的缺省，nil表示必须存在。
-- 返回：规范数字；deletedRevision允许-1，leaseUntil空串只在明确允许无租约时视为缺席，其余非法记录STORAGE_MISMATCH。
local function number(key, field, absent)
    local value = text(key, field, 16)
    if failure then
        return 0
    end
    if not value or field == 'leaseUntil' and value == '' then
        if absent == nil then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return absent
    end
    if field == 'deletedRevision' and value == '-1' then
        return -1
    end
    local result = tonumber(value)
    if not result or result > maxInteger or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    return result
end

if ARGV[6] ~= 'NORMAL' then
    return {'IDENTITY_MISMATCH'}
end
local expectedTypes = {'hash', 'zset', 'zset', 'hash', 'zset', 'zset', 'stream', 'hash', 'zset', 'hash'}
local runType
-- 所有固定发布坐标先通过类型门禁，不能先撤租约再发现结果或后续交接不可写。
for index, expected in ipairs(expectedTypes) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        runType = actual
    end
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
end
local reaping = ARGV[10] .. 'reaping'
local reapingType = redis.call('TYPE', reaping).ok
if reapingType ~= 'none' and reapingType ~= 'set' then
    return {'STORAGE_MISMATCH'}
end
local definitionSource = text(KEYS[8], 'schedulerQualifier', 128)
if failure then
    return {failure}
end
-- 即使只清理孤儿租约，也不能跨越已经声明另一来源的定义。
if definitionSource and definitionSource ~= '' and definitionSource ~= ARGV[11] then
    return {'IDENTITY_MISMATCH'}
end
if runType == 'none' then
    -- 原记录确实缺席时只解除同域孤儿索引，不制造Run或新执行入口。
    redis.call('ZREM', KEYS[2], ARGV[1])
    return {'STALE'}
end
local runID = text(KEYS[1], 'runId', 32)
local jobName = text(KEYS[1], 'jobName', 128)
local worker = text(KEYS[1], 'workerName', 128)
local source = text(KEYS[1], 'schedulerQualifier', 128)
local state = text(KEYS[1], 'state', 32)
local protocol = number(KEYS[1], 'protocolVersion', nil)
local fanout = text(KEYS[1], 'fanoutId', 32)
local snapshot = text(KEYS[1], 'snapshotId', 64)
local rootAttempt = text(KEYS[1], 'rootAttempt', 16)
local createDeadline = text(KEYS[1], 'createDeadlineAt', 16)
if failure then
    return {failure}
end
if runID ~= ARGV[1] or jobName ~= ARGV[2] or source ~= ARGV[11] or protocol > tonumber(ARGV[12])
        or not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
        or fanout and fanout ~= '' or snapshot and snapshot ~= ''
        or rootAttempt and rootAttempt ~= '' and rootAttempt ~= '0'
        or createDeadline and createDeadline ~= '' and createDeadline ~= '0' then
    return {'IDENTITY_MISMATCH'}
end
local ordinaryStates = {
    CREATED = true,
    QUEUED = true,
    BLOCKED = true,
    RUNNING = true,
    RETRY_WAIT = true,
    SUCCEEDED = true,
    FAILED = true,
    DEAD = true,
    SKIPPED = true,
    CANCELLED = true
}
if not state then
    return {'STORAGE_MISMATCH'}
end
-- Fanout创建及聚合属于独立控制路径，普通恢复不能清理它们的租约或重建入口。
if not ordinaryStates[state] then
    return {'IDENTITY_MISMATCH'}
end
if state ~= 'RUNNING' then
    -- 非运行态的本Run身份已经齐备，只清理遗留索引；不借此补写结果或解释旧owner。
    redis.call('ZREM', KEYS[2], ARGV[1])
    return {'STALE'}
end
if definitionSource ~= ARGV[11] then
    return {'IDENTITY_MISMATCH'}
end
local definitionJob = text(KEYS[8], 'jobName', 128)
local jobState = text(KEYS[8], 'state', 32)
local digest = text(KEYS[8], 'definitionDigest', 64)
local scheduleType = text(KEYS[8], 'scheduleType', 32)
local definitionTrigger = text(KEYS[8], 'trigger', 32)
local currentRevision = number(KEYS[8], 'definitionRevision', nil)
local deletedRevision = number(KEYS[8], 'deletedRevision', -1)
local maxAttempts = number(KEYS[8], 'maxAttempts', nil)
local retryBase = number(KEYS[8], 'retryDelayMs', nil)
local interval = number(KEYS[8], 'intervalMs', nil)
local shard = number(KEYS[8], 'scheduleShard', nil)
if failure then
    return {failure}
end
if definitionJob ~= ARGV[2] then
    return {'IDENTITY_MISMATCH'}
end
if currentRevision <= 0 or deletedRevision > currentRevision or maxAttempts <= 0 or retryBase <= 0
        or not digest or not scheduleType or not definitionTrigger
        or (jobState ~= 'ENABLED' and jobState ~= 'DISABLED' and jobState ~= 'PAUSED'
        and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
    return {'STORAGE_MISMATCH'}
end
if maxAttempts > 2147483647 then
    return {'LIMIT'}
end
-- 当前策略必须仍是调用方冻结的发布声明；恢复不能把过时重试或调度参数写到新定义。
if string.format('%.0f', currentRevision) ~= ARGV[13] or digest ~= ARGV[14]
        or string.format('%.0f', maxAttempts) ~= ARGV[3] or string.format('%.0f', retryBase) ~= ARGV[15]
        or scheduleType ~= ARGV[16] or string.format('%.0f', interval) ~= ARGV[17]
        or string.format('%.0f', shard) ~= ARGV[18] or definitionTrigger ~= ARGV[19] then
    return {'POLICY_MISMATCH'}
end
local owner = text(KEYS[1], 'owner', 386)
local attempt = number(KEYS[1], 'attempt', nil)
local token = number(KEYS[1], 'attemptToken', nil)
local lease = number(KEYS[1], 'leaseUntil', nil)
local runRevision = number(KEYS[1], 'definitionRevision', nil)
local fence = number(KEYS[10], ARGV[2], nil)
local trigger = text(KEYS[1], 'triggerType', 32)
if failure then
    return {failure}
end
if not owner or owner == '' or attempt <= 0 or token <= 0 or lease <= 0 or runRevision <= 0 or not trigger then
    return {'STORAGE_MISMATCH'}
end
if attempt > 2147483647 then
    return {'LIMIT'}
end
-- 旧Run可引用更早定义或Worker，恢复只撤权及入visible；未来修订尚未发布时不能借旧策略恢复它。
if runRevision > currentRevision then
    return {'POLICY_MISMATCH'}
end
if fence < token then
    return {'FENCING_REGRESSION'}
end
local occupied = text(KEYS[4], ARGV[2], 32)
if failure then
    return {failure}
end
if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {'IDENTITY_MISMATCH'}
end
local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
-- 缺席或错位的恢复索引是部分发布，不是到期证据，也不能用恢复暗中补偿新租约。
if not score or score ~= lease then
    return {'STORAGE_MISMATCH'}
end
local stamp = redis.call('TIME')
local seconds = tonumber(stamp[1])
local micros = tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local checkedNow = seconds * 1000 + math.floor(micros / 1000)
if checkedNow <= 0 or checkedNow > maxInteger then
    return {'CLOCK_MISMATCH'}
end
-- TIME与双份租约在同一步复验；先发生的续租会让本次扫描停止，不得撤销已经延长的新截止。
if lease > checkedNow then
    return {'NOT_DUE', string.format('%.0f', lease)}
end
local deleted = jobState == 'DELETED' or runRevision <= deletedRevision
local retry = not deleted and attempt < maxAttempts
for _, duration in ipairs({tonumber(ARGV[4]), tonumber(ARGV[5]), interval}) do
    if duration < 0 or duration > maxInteger - checkedNow then
        return {'CLOCK_MISMATCH'}
    end
end
if not retry and (trigger == 'FIXED_DELAY' or trigger == 'MISFIRE') and jobState == 'ENABLED' and scheduleType == 'FIXED_DELAY'
        and runRevision == currentRevision then
    if interval <= 0 or not text(KEYS[1], 'logicalFireAt', 16) then
        return {'STORAGE_MISMATCH'}
    end
    number(KEYS[1], 'logicalFireAt', nil)
end
if failure then
    return {failure}
end

local knownStates = {
    CREATED = true,
    QUEUED = true,
    BLOCKED = true,
    RUNNING = true,
    RETRY_WAIT = true,
    FANOUT_CREATING = true,
    WAITING_CHILDREN = true,
    AWAITING_CAPABILITY = true,
    AWAITING_RECEIPT = true,
    RECEIVED = true,
    SUCCEEDED = true,
    FAILED = true,
    DEAD = true,
    SKIPPED = true,
    CANCELLED = true
}

-- inspectQueuedRun 业务作用：在槽释放及队首弹出前完整核对有界候选来源，防止先提交本Run再遇到可预见的异域或类型错误。
-- 参数说明：
-- - member：将被解释的waitq稳定Run身份。
-- - rawScore：原非负共同精确逻辑时刻。
-- 返回：可处理时nil；缺席记录只允许清除坐标，其余畸形、越界或身份冲突拒绝，不读载荷。
local function inspectQueuedRun(member, rawScore)
    if string.len(member) ~= 32 or not string.match(member, '^[0-9a-f]+$') then
        return 'IDENTITY_MISMATCH'
    end
    local score = tonumber(rawScore)
    if not score or score < 0 or score > maxInteger or score ~= math.floor(score) then
        return 'STORAGE_MISMATCH'
    end
    local key = ARGV[10] .. 'run:' .. member
    local kind = redis.call('TYPE', key).ok
    if kind == 'none' then
        return nil
    end
    if kind ~= 'hash' then
        return 'STORAGE_MISMATCH'
    end
    if text(key, 'runId', 32) ~= member or text(key, 'jobName', 128) ~= ARGV[2]
            or text(key, 'schedulerQualifier', 128) ~= ARGV[11] then
        return failure or 'IDENTITY_MISMATCH'
    end
    local worker = text(key, 'workerName', 128)
    local state = text(key, 'state', 32)
    local revision = number(key, 'definitionRevision', nil)
    if failure then
        return failure
    end
    if not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or revision <= 0 or not knownStates[state] then
        return 'STORAGE_MISMATCH'
    end
    if state == 'BLOCKED' then
        local owner = text(key, 'owner', 386)
        local lease = number(key, 'leaseUntil', 0)
        if failure then
            return failure
        end
        -- BLOCKED不能同时宣称有活动owner或租约；这类半完成记录不能被串行交接暗中复活。
        if owner and owner ~= '' or lease ~= 0 then
            return 'STORAGE_MISMATCH'
        end
    end
    return nil
end


if occupied == ARGV[1] then
    -- 重试保留self队列坐标并占一次弹出；终态先移除self，预检只覆盖真正可能触达的有限队首。
    local last = retry and 99 or 100
    local candidates = redis.call('ZRANGE', KEYS[5], 0, last, 'WITHSCORES')
    local inspected = 0
    for index = 1, #candidates, 2 do
        if retry or candidates[index] ~= ARGV[1] then
            if candidates[index] ~= ARGV[1] then
                local rejected = inspectQueuedRun(candidates[index], candidates[index + 1])
                if rejected then
                    return {rejected}
                end
            end
            inspected = inspected + 1
            if inspected == 100 then
                break
            end
        end
    end
end

-- 全部权威与有限后续坐标通过后才允许撤旧owner；恢复不要求调用方持有原owner或token。
local now = checkedNow
local wakeDelayMs = -1
redis.call('ZREM', KEYS[2], ARGV[1])
local releasedSlot = false
if redis.call('HGET', KEYS[4], ARGV[2]) == ARGV[1] then
    redis.call('HDEL', KEYS[4], ARGV[2])
    releasedSlot = true
end
local attempt = tonumber(redis.call('HGET', KEYS[1], 'attempt') or '0')
local jobState = redis.call('HGET', KEYS[8], 'state')
local deletedRevision = tonumber(redis.call('HGET', KEYS[8], 'deletedRevision') or '-1')
local runRevision = tonumber(redis.call('HGET', KEYS[1], 'definitionRevision') or '0')
local deletedByFence = jobState == 'DELETED' or runRevision <= deletedRevision
local nextState = deletedByFence and 'CANCELLED'
        or (attempt < tonumber(ARGV[3]) and 'RETRY_WAIT' or 'DEAD')
redis.call('HSET', KEYS[1], 'state', nextState, 'owner', '', 'leaseUntil', '', 'errorType', 'LEASE_EXPIRED')
if nextState == 'RETRY_WAIT' then
    local nextVisibleAt = now + tonumber(ARGV[4])
    redis.call('HSET', KEYS[1], 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[1])
    wakeDelayMs = tonumber(ARGV[4])
else
    redis.call('ZREM', KEYS[3], ARGV[1])
    redis.call('ZREM', KEYS[5], ARGV[1])
    redis.call('ZREM', KEYS[6], ARGV[1])
    local terminalResult = deletedByFence and 'JOB_DELETED' or 'LEASE_EXPIRED'
    redis.call('HSET', KEYS[1], 'finishedAt', now, 'resultCode', terminalResult)
    redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[1], 'state', nextState, 'resultCode', terminalResult)
    redis.call('PEXPIRE', KEYS[1], ARGV[5])
    -- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
    -- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
    -- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
    local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
    if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
            and redis.call('HGET', KEYS[8], 'state') == 'ENABLED'
            and redis.call('HGET', KEYS[8], 'scheduleType') == 'FIXED_DELAY'
            and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[8], 'definitionRevision') then
        local nextFireAt = now + tonumber(redis.call('HGET', KEYS[8], 'intervalMs') or '0')
        redis.call('HSET', KEYS[8], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
                'nextFireAt', nextFireAt)
        redis.call('ZADD', KEYS[9], nextFireAt, ARGV[2])
    end
end
if releasedSlot then
    -- 仅有实际释放当前串行槽的恢复者可处理下一队首。删除 fence 内成员直接终态化；任务已用
    -- 更高修订号重建时继续越过旧成员，直到首个新修订成员进入可见索引。
    local prefix = ARGV[10]
    local handoffComplete = false
    for index = 1, 100 do
        local nextEntry = redis.call('ZPOPMIN', KEYS[5], 1)
        if not nextEntry[1] then
            handoffComplete = true
            break
        end
        local nextRunKey = prefix .. 'run:' .. nextEntry[1]
        if redis.call('HGET', nextRunKey, 'state') == 'BLOCKED' then
            local nextRevision = tonumber(redis.call('HGET', nextRunKey, 'definitionRevision') or '0')
            if jobState == 'DELETED' or nextRevision <= deletedRevision then
                redis.call('HSET', nextRunKey, 'state', 'CANCELLED', 'finishedAt', now,
                        'resultCode', 'JOB_DELETED')
                redis.call('ZREM', KEYS[2], nextEntry[1])
                redis.call('ZREM', KEYS[3], nextEntry[1])
                redis.call('ZREM', KEYS[6], nextEntry[1])
                redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*',
                        'runId', nextEntry[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                redis.call('PEXPIRE', nextRunKey, ARGV[5])
            else
                -- 租约恢复与正常完成使用同一可见性门禁，暂停时不创建新的派发消息。
                local visibleAt = now
                redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', visibleAt)
                redis.call('ZADD', KEYS[3], visibleAt, nextEntry[1])
                wakeDelayMs = 0
                handoffComplete = true
                break
            end
        end
    end
    -- 单次恢复脚本最多处理固定数量的队首；余量交给 reaper 续接，避免长积压独占 Redis。
    if not handoffComplete and redis.call('ZCARD', KEYS[5]) > 0 then
        redis.call('SADD', prefix .. 'reaping', ARGV[2])
    end
end
return {'OK', nextState, string.format('%.0f', now), string.format('%.0f', wakeDelayMs)}
