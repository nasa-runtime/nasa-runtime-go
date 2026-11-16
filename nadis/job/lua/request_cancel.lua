-- 业务作用：取消原普通Run；运行中只发布协作信号，未开始的Run原子收口并按实际串行槽资格交接队首。
-- KEYS沿共同9键合同；ARGV前四项为runId、jobName、retention及prefix，随后为原来源与最大协议。
-- 返回NOT_FOUND、ALREADY_COMPLETED、{OK}、{OK,-1或0}或固定拒绝；全部可预见门禁在第一次写入前检查。
local maxInteger = 9007199254740991
local failure

-- text 业务作用：只读取有界控制字段，载荷和异常元数据不能放大取消原子段。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - field：固定控制字段。
-- - limit：允许的字节上限。
-- 返回：字段文本或缺席nil；超限记录LIMIT，不继续发布。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, field) or nil
end

-- number 业务作用：只允许共同精确整数参与删除fence、租约、保留与固定延迟计算。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - field：固定数字字段。
-- - absent：缺席或空租约允许的缺省，nil表示必须存在。
-- 返回：规范整数；deletedRevision允许-1，非法材料记录STORAGE_MISMATCH并拒绝发布。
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
    if not result or result > maxInteger or value ~= '0' and not string.match(value, '^[1-9][0-9]*$') then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    return result
end

local runType
local types = {'hash', 'zset', 'zset', 'zset', 'hash', 'zset', 'stream', 'hash', 'zset'}
-- 类型和后续收敛入口先核对，不能先写取消终态再发现完成索引或串行队列不可写。
for index, expected in ipairs(types) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        runType = actual
    end
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
end
local reapingType = redis.call('TYPE', ARGV[4] .. 'reaping').ok
if reapingType ~= 'none' and reapingType ~= 'set' then
    return {'STORAGE_MISMATCH'}
end
local definitionSource = text(KEYS[8], 'schedulerQualifier', 128)
if failure then
    return {failure}
end
if definitionSource and definitionSource ~= '' and definitionSource ~= ARGV[5] then
    return {'IDENTITY_MISMATCH'}
end
if runType == 'none' then
    return {'NOT_FOUND'}
end
local state = text(KEYS[1], 'state', 32)
local runID = text(KEYS[1], 'runId', 32)
local jobName = text(KEYS[1], 'jobName', 128)
local worker = text(KEYS[1], 'workerName', 128)
local source = text(KEYS[1], 'schedulerQualifier', 128)
local protocol = number(KEYS[1], 'protocolVersion', nil)
local runRevision = number(KEYS[1], 'definitionRevision', nil)
local fanout = text(KEYS[1], 'fanoutId', 32)
local snapshot = text(KEYS[1], 'snapshotId', 64)
local rootAttempt = text(KEYS[1], 'rootAttempt', 16)
local createDeadline = text(KEYS[1], 'createDeadlineAt', 16)
if failure then
    return {failure}
end
if runID ~= ARGV[1] or jobName ~= ARGV[2] or source ~= ARGV[5]
        or not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
        or protocol <= 0 or protocol > tonumber(ARGV[6])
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
-- Fanout取消涉及桶内准入和跨槽对账，普通入口不能伪造这些状态已经退出。
if not ordinaryStates[state] or runRevision <= 0 then
    return {'IDENTITY_MISMATCH'}
end
if state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD' or state == 'SKIPPED' or state == 'CANCELLED' then
    return {'ALREADY_COMPLETED'}
end
local definitionJob = text(KEYS[8], 'jobName', 128)
local jobState = text(KEYS[8], 'state', 32)
local revision = number(KEYS[8], 'definitionRevision', nil)
local deletedRevision = number(KEYS[8], 'deletedRevision', -1)
local owner = text(KEYS[1], 'owner', 386)
local lease = number(KEYS[1], 'leaseUntil', 0)
local attempt = number(KEYS[1], 'attempt', nil)
local token = number(KEYS[1], 'attemptToken', 0)
if failure then
    return {failure}
end
if definitionSource ~= ARGV[5] or definitionJob ~= ARGV[2] then
    return {'IDENTITY_MISMATCH'}
end
if revision < runRevision or deletedRevision > revision or attempt > 2147483647
        or (jobState ~= 'ENABLED' and jobState ~= 'DISABLED' and jobState ~= 'PAUSED'
        and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
    return {'STORAGE_MISMATCH'}
end
if state == 'RUNNING' then
    if not owner or owner == '' or lease <= 0 or attempt <= 0 or token <= 0 then
        return {'STORAGE_MISMATCH'}
    end
elseif owner and owner ~= '' or lease ~= 0 then
    -- 未开始记录仍持有活动owner或租约意味着半完成发布，取消不能把真实业务伪装成已经终止。
    return {'STORAGE_MISMATCH'}
end
local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not seconds or not micros or seconds < 0 or micros < 0 or micros >= 1000000
        or seconds ~= math.floor(seconds) or micros ~= math.floor(micros)
        or seconds > math.floor(maxInteger / 1000) then
    return {'CLOCK_MISMATCH'}
end
local checkedNow = seconds * 1000 + math.floor(micros / 1000)
if checkedNow <= 0 or checkedNow > maxInteger then
    return {'CLOCK_MISMATCH'}
end
local occupied = text(KEYS[5], ARGV[2], 32)
if failure then
    return {failure}
end
if occupied and (#occupied ~= 32 or string.find(occupied, '[^0-9a-f]')) then
    return {'IDENTITY_MISMATCH'}
end
if state ~= 'RUNNING' then
    if checkedNow > maxInteger - tonumber(ARGV[3]) then
        return {'CLOCK_MISMATCH'}
    end
    local trigger = text(KEYS[1], 'triggerType', 32)
    local scheduleType = text(KEYS[8], 'scheduleType', 32)
    if trigger == 'FIXED_DELAY' and jobState == 'ENABLED' and scheduleType == 'FIXED_DELAY' and runRevision == revision then
        local interval = number(KEYS[8], 'intervalMs', nil)
        number(KEYS[1], 'logicalFireAt', nil)
        if failure then
            return {failure}
        end
        if interval <= 0 then
            return {'STORAGE_MISMATCH'}
        end
        if interval > maxInteger - checkedNow then
            return {'CLOCK_MISMATCH'}
        end
    end
    if failure then
        return {failure}
    end
end

-- inspectQueuedRun 业务作用：先核对真正可能弹出的有限队首，不能在本Run终态后才遇到可预见的异域或活动租约。
-- 参数说明：
-- - member：原waitq成员身份。
-- - rawScore：原队列分数。
-- 返回：合法或缺席时nil；身份、类型、普通角色、数字或BLOCKED权威不成立时固定拒绝，不读取载荷。
local function inspectQueuedRun(member, rawScore)
    if #member ~= 32 or string.find(member, '[^0-9a-f]') then
        return 'IDENTITY_MISMATCH'
    end
    local score = tonumber(rawScore)
    if not score or score < 0 or score > maxInteger or score ~= math.floor(score) then
        return 'STORAGE_MISMATCH'
    end
    local key = ARGV[4] .. 'run:' .. member
    local kind = redis.call('TYPE', key).ok
    if kind == 'none' then
        return nil
    end
    if kind ~= 'hash' then
        return 'STORAGE_MISMATCH'
    end
    if text(key, 'runId', 32) ~= member or text(key, 'jobName', 128) ~= ARGV[2]
            or text(key, 'schedulerQualifier', 128) ~= ARGV[5] then
        return failure or 'IDENTITY_MISMATCH'
    end
    local worker = text(key, 'workerName', 128)
    local state = text(key, 'state', 32)
    local revision = number(key, 'definitionRevision', nil)
    local protocol = number(key, 'protocolVersion', nil)
    local fanout = text(key, 'fanoutId', 32)
    local snapshot = text(key, 'snapshotId', 64)
    local rootAttempt = text(key, 'rootAttempt', 16)
    local createDeadline = text(key, 'createDeadlineAt', 16)
    if failure then
        return failure
    end
    if not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or not ordinaryStates[state] or revision <= 0 or protocol <= 0 or protocol > tonumber(ARGV[6])
            or fanout and fanout ~= '' or snapshot and snapshot ~= ''
            or rootAttempt and rootAttempt ~= '' and rootAttempt ~= '0'
            or createDeadline and createDeadline ~= '' and createDeadline ~= '0' then
        return 'IDENTITY_MISMATCH'
    end
    if state == 'BLOCKED' then
        local owner = text(key, 'owner', 386)
        local lease = number(key, 'leaseUntil', 0)
        if failure then
            return failure
        end
        if owner and owner ~= '' or lease ~= 0 then
            return 'STORAGE_MISMATCH'
        end
    end
    return nil
end

if state ~= 'RUNNING' and (occupied == ARGV[1] or state == 'QUEUED' and not occupied) then
    -- 本Run先从waitq移除，最多100个其它成员才可能被后续交接触达，预检不能漏掉移除后的最后一项。
    local candidates = redis.call('ZRANGE', KEYS[6], 0, 100, 'WITHSCORES')
    local inspected = 0
    for index = 1, #candidates, 2 do
        if candidates[index] ~= ARGV[1] then
            local rejected = inspectQueuedRun(candidates[index], candidates[index + 1])
            if rejected then
                return {rejected}
            end
            inspected = inspected + 1
            if inspected == 100 then
                break
            end
        end
    end
end
local now = checkedNow
if state == 'RUNNING' then
    -- 业务线程可能正在执行外部副作用，此处只设置协作式门禁，由 checkpoint/续期传递。
    redis.call('HSET', KEYS[1], 'cancelRequestedAt', now)
    return {'OK'}
end
redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'CANCELLED')
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[1])
redis.call('ZREM', KEYS[6], ARGV[1])
local releaseNext = false
local currentOwner = redis.call('HGET', KEYS[5], ARGV[2])
if currentOwner == ARGV[1] then
    redis.call('HDEL', KEYS[5], ARGV[2])
    releaseNext = true
elseif state == 'QUEUED' and not currentOwner then
    -- 已从 waitq 提升但尚未 start 的队首没有 running 记录，取消后必须继续开放下一队首。
    releaseNext = true
end
redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*', 'runId', ARGV[1], 'state', 'CANCELLED')
redis.call('PEXPIRE', KEYS[1], ARGV[3])
-- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
-- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
-- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
if redis.call('HGET', KEYS[1], 'triggerType') == 'FIXED_DELAY'
        and redis.call('HGET', KEYS[8], 'state') == 'ENABLED'
        and redis.call('HGET', KEYS[8], 'scheduleType') == 'FIXED_DELAY'
        and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[8], 'definitionRevision') then
    local nextFireAt = now + tonumber(redis.call('HGET', KEYS[8], 'intervalMs') or '0')
    redis.call('HSET', KEYS[8], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
            'nextFireAt', nextFireAt)
    redis.call('ZADD', KEYS[9], nextFireAt, ARGV[2])
end
if releaseNext then
    -- 只有占有串行槽或已成为无 running 记录的队首时，取消才负责交接；删除 fence 内的旧成员
    -- 直接终态化，单次最多处理固定数量，余量由 reaper 继续推进。
    local prefix = ARGV[4]
    local jobState = redis.call('HGET', KEYS[8], 'state')
    local deletedRevision = tonumber(redis.call('HGET', KEYS[8], 'deletedRevision') or '-1')
    local handoffComplete = false
    for index = 1, 100 do
        local nextEntry = redis.call('ZPOPMIN', KEYS[6], 1)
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
                redis.call('ZREM', KEYS[4], nextEntry[1])
                redis.call('XADD', KEYS[7], 'MAXLEN', '~', 100000, '*',
                        'runId', nextEntry[1], 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
                redis.call('PEXPIRE', nextRunKey, ARGV[3])
            else
                redis.call('HSET', nextRunKey, 'state', 'QUEUED', 'nextVisibleAt', now)
                redis.call('ZADD', KEYS[2], now, nextEntry[1])
                handoffComplete = true
                return {'OK', '0'}
            end
        end
    end
    if not handoffComplete and redis.call('ZCARD', KEYS[6]) > 0 then
        redis.call('SADD', prefix .. 'reaping', ARGV[2])
    end
end
return {'OK', '-1'}
