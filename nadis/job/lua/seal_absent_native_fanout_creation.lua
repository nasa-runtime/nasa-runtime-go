-- 业务作用：在真正缺席的原生桶中保留原尝试的超时或删除屏障，阻断迟到的原生 begin 和 commit。
-- KEYS：原根、watch、GC、回执、Ready、租约和原范围分片。ARGV：原尝试身份、保护摘要与两槽时钟。
-- 返回：同一屏障首次确认、当前采用或真实桶先赢。普通根结果由独立普通槽操作完成。
local maximum = 9007199254740991
local root, watch, gc = KEYS[1], KEYS[2], KEYS[3]

-- integer 业务作用：只允许精确原截止与当前观察进入跨槽保护时限。
-- 参数说明：
-- - value：有界的原持久数字或固定参数。
-- 返回：规范非负值或 nil。
local function integer(value)
    if type(value) ~= 'string' or #value > 16 or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if number <= maximum then
        return number
    end
    return nil
end

local deleting = #ARGV == 14 and ARGV[14] == 'JOB_DELETED'
if #ARGV ~= 13 and not deleting then
    return {'RECORD'}
end
local phase = deleting and 'nativeAbsentCreationDeletedAt' or 'nativeAbsentCreationTimeoutAt'
local state = deleting and 'CANCELLED' or 'FAILED'
local outcome = deleting and 'JOB_DELETED' or 'FAILED'
local reason = deleting and 'JOB_DELETED' or 'FANOUT_CREATE_TIMEOUT'
local total, cutoff, observed, drift, budget = integer(ARGV[7]), integer(ARGV[8]), integer(ARGV[11]), integer(ARGV[12]), integer(ARGV[13])
if not total or total < 1 or total > 1024 or #KEYS ~= 6 + total or not cutoff or cutoff <= 0 or not observed or observed < cutoff
        or not drift or not budget or budget <= 0 or budget > 30000 then
    return {'RECORD'}
end
local kind = redis.call('TYPE', root).ok
if kind ~= 'none' and kind ~= 'hash' then
    return {'RECORD'}
end
if kind == 'hash' and redis.call('HEXISTS', root, phase) == 0 then
    -- 真实桶或其它原因的原缺席保护已经赢得该坐标，当前删除或超时不能覆盖已知责任。
    return {'EXISTS'}
end
for i = 2, 6 do
    local indexType = redis.call('TYPE', KEYS[i]).ok
    if indexType ~= 'none' and indexType ~= 'zset' then
        return {'RECORD'}
    end
end
if (kind == 'none' and redis.call('ZSCORE', watch, ARGV[1])) or redis.call('ZSCORE', gc, ARGV[1]) then
    return {'RECORD'}
end
for offset = 0, total - 1 do
    if redis.call('EXISTS', KEYS[7 + offset]) ~= 0 then
        return {'UNSETTLED'}
    end
    local member = ARGV[1] .. ':' .. tostring(offset)
    for i = 4, 6 do
        if redis.call('ZSCORE', KEYS[i], member) then
            return {'UNSETTLED'}
        end
    end
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > maximum or observed - now > drift or now - observed > budget + drift then
    return {'RECORD'}
end
local names = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal',
    deleting and 'nativeAbsentDeletionDeadlineAt' or 'createDeadlineAt', 'nativeAbsentCreationSnapshotId', 'nativeAbsentCreationIntent'}
if kind == 'hash' then
    for i, name in ipairs(names) do
        if redis.call('HSTRLEN', root, name) ~= #ARGV[i] or redis.call('HGET', root, name) ~= ARGV[i] then
            return {'UNSETTLED'}
        end
    end
    local protected = integer(redis.call('HGET', root, phase))
    local reconciledText = redis.call('HGET', root, 'reconciledAt')
    local reconciled = not reconciledText and 0 or integer(reconciledText)
    if redis.call('HLEN', root) ~= (reconciledText and 16 or 15) or redis.call('HGET', root, 'state') ~= state
            or redis.call('HGET', root, 'expireAt') ~= '9007199254740991' or redis.call('PTTL', root) ~= -1
            or redis.call('HGET', root, 'resultCode') ~= outcome or redis.call('HGET', root, 'errorType') ~= reason
            or not protected or protected <= 0 or protected > now or cutoff - protected > drift
            or not reconciled or reconciled > now or (reconciledText and reconciled < protected) then
        return {'UNSETTLED'}
    end
    return {'ADOPTED', string.format('%.0f', protected), string.format('%.0f', now)}
end
local nowText = string.format('%.0f', now)
local fields = {'state', state, phase, nowText, 'errorType', reason,
    'resultCode', outcome, 'expireAt', '9007199254740991'}
for i, name in ipairs(names) do
    fields[#fields + 1] = name
    fields[#fields + 1] = ARGV[i]
end
-- 单条写先封闭原物理范围。保护不创建实际快照或 GC 索引，原生延迟动作仍受该键和固定保留约束。
redis.call('HSET', root, unpack(fields))
return {'OK', nowText, nowText}
