-- 业务作用：以已到期的原普通等待保护同一原生已提交桶，关闭新的分片执行并安排当前取消看门。
-- KEYS：原根、看门索引、桶完成流。ARGV：同一普通等待的身份、固定截止、观察时刻与剩余预算。
-- 返回：本次保护、已有相容保护或确定拒绝。分片撤销由后续取消批次处理。
local maximum = 9007199254740991
local root, watch, completion = unpack(KEYS)
local oversized = false

-- field 业务作用：限制关闭原权限所需的根字段读取。
-- 参数说明：
-- - name：固定根字段名。
-- - bytes：最大字段大小。
-- 返回：有界原文本或 nil，超量先登记拒绝。
local function field(name, bytes)
    if redis.call('HSTRLEN', root, name) > bytes then
        oversized = true
        return nil
    end
    return redis.call('HGET', root, name) or nil
end

-- integer 业务作用：解析原截止及两槽时刻，防止用失真时钟发布保护。
-- 参数说明：
-- - value：规范持久数字。
-- 返回：精确非负整数或 nil。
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

if #KEYS ~= 3 or #ARGV ~= 12 then
    return {'RECORD'}
end
local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {'COORDINATION'}
end
if kind ~= 'hash' then
    return {'RECORD'}
end
for i, name in ipairs({'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal', 'snapshotId'}) do
    if field(name, #ARGV[i]) ~= ARGV[i] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
-- 首投或另一次关闭写入可能尚未完整，不能覆盖其原责任或重复保护。
if redis.call('HEXISTS', root, 'nativeCancellationPendingCursor') == 1
        or redis.call('HEXISTS', root, 'nativeDeliveryPendingCursor') == 1 then
    return {'UNSETTLED'}
end
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'CONTRACT'}
    end
end
local state = field('state', 32)
if state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN' and state ~= 'CANCELLING' then
    return {oversized and 'RECORD' or 'COORDINATION'}
end
local total, due, observed, drift, budget = integer(ARGV[7]), integer(ARGV[9]), integer(ARGV[10]), integer(ARGV[11]), integer(ARGV[12])
local committedText = field('committedAt', 16)
local committed = integer(committedText)
local nextWatch = integer(field('nextWatchAt', 16))
local cursor = integer(field('cancelCursor', 16) or '0')
local reason = field('cancelReason', 4096) or ''
if oversized or not total or total <= 0 or total > 1024 or not due or due <= 0 or not observed or observed < due
        or not drift or not budget or budget <= 0 or budget > 30000 or not committed or committed <= 0 or not nextWatch or nextWatch < committed
        or not cursor or cursor > total or field('createdShardCount', 16) ~= ARGV[7]
        or redis.call('TYPE', watch).ok ~= 'zset' or redis.call('TYPE', completion).ok ~= 'stream' then
    return {'RECORD'}
end
local score = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if not score or score < committed or score > maximum or score % 1 ~= 0
        or state == 'CANCELLING' and score ~= nextWatch then
    return {'RECORD'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > maximum or now < committed or observed - now > drift or now - observed > budget + drift then
    return {'RECORD'}
end
local rows = redis.call('XRANGE', completion, committedText,
    string.format('%.0f', committed + math.min(drift, now - committed)), 'COUNT', 1025)
local matches = 0
for _, row in ipairs(rows) do
    local cells = row[2]
    if #cells == 6 and cells[1] == 'event' and cells[2] == 'FANOUT_COMMITTED' and cells[3] == 'fanoutId'
            and cells[4] == ARGV[1] and cells[5] == 'rootRunId' and cells[6] == ARGV[2] then
        matches = matches + 1
    end
end
if matches ~= 1 or #rows > 1024 then
    return {'RECORD'}
end
local nowText = string.format('%.0f', now)
if state == 'CANCELLING' then
    -- 其它控制方已经关闭根后沿其首个原因推进，等待到期不会覆盖已有会话。
    return {'ADOPTED', nowText}
end
if reason ~= '' or cursor ~= 0 then
    return {'RECORD'}
end
-- 同槽先关闭新的执行权，再发布到期看门。中断时持久保留未决，不能重放本次关闭。
redis.call('HSET', root, 'state', 'CANCELLING', 'cancelReason', 'WAIT_TIMEOUT', 'cancelCursor', '0',
    'nextWatchAt', nowText, 'nativeCancellationPendingCursor', '0')
redis.call('ZADD', watch, nowText, ARGV[1])
redis.call('HDEL', root, 'nativeCancellationPendingCursor')
return {'OK', nowText}
