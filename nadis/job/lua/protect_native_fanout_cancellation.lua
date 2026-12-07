-- 业务作用：按普通槽已确认的协作信号、等待到期或删除约束关闭同一原生桶的新执行权，并安排当前取消看门。
-- KEYS：原根、看门索引、桶完成流。ARGV：同一普通尝试的身份、原截止、时钟预算与显式取消原因。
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

local requested = #ARGV == 13 and (ARGV[13] == 'CANCEL_REQUESTED' or ARGV[13] == 'JOB_DELETED')
local deleting = requested and ARGV[13] == 'JOB_DELETED'
if #KEYS ~= 3 or (#ARGV ~= 12 and not requested) then
    return {'RECORD'}
end
local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {deleting and 'MISSING' or 'COORDINATION'}
end
if kind ~= 'hash' then
    return {'RECORD'}
end
if redis.call('HEXISTS', root, 'nativeAbsentCreationDeletedAt') == 1
        or redis.call('HEXISTS', root, 'nativeAbsentCreationSealedAt') == 1
        or redis.call('HEXISTS', root, 'nativeAbsentCreationTimeoutAt') == 1 then
    -- 缺席屏障只是该原尝试的保护责任，沿原删除证明采用，不能将其当作可执行桶。
    return {deleting and 'MISSING' or 'COORDINATION'}
end
for i, name in ipairs({'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier', 'shardTotal', 'snapshotId'}) do
    if field(name, #ARGV[i]) ~= ARGV[i] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
-- 首投或另一次关闭写入可能尚未完整，不能覆盖其原责任或重复保护。
if redis.call('HEXISTS', root, 'nativeCancellationPendingCursor') == 1
        or redis.call('HEXISTS', root, 'nativeDeliveryPendingCursor') == 1
        or redis.call('HEXISTS', root, 'nativeCreationTimeoutPendingAt') == 1 then
    return {'UNSETTLED'}
end
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'CONTRACT'}
    end
end
local state = field('state', 32)
if state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN' and state ~= 'CANCELLING' and (not requested or state ~= 'CREATING') then
    return {oversized and 'RECORD' or 'COORDINATION'}
end
local total, due, observed, drift, budget = integer(ARGV[7]), integer(ARGV[9]), integer(ARGV[10]), integer(ARGV[11]), integer(ARGV[12])
local committedText = field('committedAt', 16) or '0'
local committed = integer(committedText)
local created = integer(field('createdAt', 16))
local nextWatch = integer(field('nextWatchAt', 16))
local cursor = integer(field('cancelCursor', 16) or '0')
local reason = field('cancelReason', 4096) or ''
local built = integer(field('createdShardCount', 16))
local completionKind = redis.call('TYPE', completion).ok
if oversized or not total or total <= 0 or total > 1024 or not due or due <= 0 or not observed or observed <= 0
        or (not requested and observed < due) or not drift or not budget or budget <= 0 or budget > 30000
        or not created or created <= 0 or not committed or not nextWatch or not cursor or cursor > total or not built or built > total
        or redis.call('TYPE', watch).ok ~= 'zset' then
    return {'RECORD'}
end
if committed == 0 then
    local cutoff = integer(field('createDeadlineAt', 16))
    -- 从未提交的根只能保有初始创建范围，关闭时不得采用已经存在执行投递的记录。
    if not requested or (state ~= 'CREATING' and state ~= 'CANCELLING')
            or not cutoff or cutoff <= created or field('deliveryCursor', 16) ~= '0'
            or (completionKind ~= 'stream' and completionKind ~= 'none') then
        return {'RECORD'}
    end
elseif state == 'CREATING' or committed < created or built ~= total or completionKind ~= 'stream' then
    return {'RECORD'}
end
local started = committed == 0 and created or committed
local score = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if not score or score < started or score > maximum or score % 1 ~= 0 or nextWatch < started
        or (committed == 0 or state == 'CANCELLING') and score ~= nextWatch then
    return {'RECORD'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > maximum or now < started or observed - now > drift or now - observed > budget + drift then
    return {'RECORD'}
end
if committed > 0 then
    -- 普通信号只授权关闭其原提交范围，不能把其它来源或部分发布当作有效转移。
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
end
local nowText = string.format('%.0f', now)
if state == 'CANCELLING' then
    -- 其它控制方已经关闭根后沿其首个原因推进，等待到期不会覆盖已有会话。
    return {'ADOPTED', nowText}
end
if oversized or reason ~= '' or cursor ~= 0 then
    return {'RECORD'}
end
-- 同槽先关闭新的执行权，再发布到期看门。中断时持久保留未决，不能重放本次关闭。
redis.call('HSET', root, 'state', 'CANCELLING', 'cancelReason', requested and ARGV[13] or 'WAIT_TIMEOUT', 'cancelCursor', '0',
    'nextWatchAt', nowText, 'nativeCancellationPendingCursor', '0')
redis.call('ZADD', watch, nowText, ARGV[1])
redis.call('HDEL', root, 'nativeCancellationPendingCursor')
return {'OK', nowText}
