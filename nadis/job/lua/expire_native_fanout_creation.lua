-- 业务作用：以当前桶的到期事实结束原生 Fanout 创建，关闭分片执行资格并发布原回收与对账坐标。
-- KEYS：原根、根看门、桶完成流与 GC。ARGV：已确认的原根身份、到期分数、原观察时刻与根保留毫秒。
-- 返回：完整 FAILED 回执、当前权威变化、独立创建合同或明确拒绝。半次发布保留待协调标记。
local maximum = 9007199254740991
local root, watch, completion, gc = unpack(KEYS)

-- integer 业务作用：保持创建截止、时钟与保留期在服务端原子操作的精确整数域。
-- 参数说明：
-- - value：持久字段或有界参数的十进制文本。
-- 返回：规范非负数，缺席或超出精确域时为空。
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

if #KEYS ~= 4 or #ARGV ~= 9 then
    return {'STORAGE_MISMATCH'}
end
local limit = false

-- field 业务作用：在受检原根上只读取有界身份与创建证据，不读取冻结快照或业务参数。
-- 参数说明：
-- - name：固定原根字段名。
-- - bytes：单字段可读取的最大字节数。
-- 返回：存在且有界的原值，否则为空；超量记录限制状态。
local function field(name, bytes)
    if redis.call('HSTRLEN', root, name) > bytes then
        limit = true
        return nil
    end
    return redis.call('HGET', root, name) or nil
end

local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {'STALE'}
end
if kind ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
for index, name in ipairs({'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}) do
    if field(name, #ARGV[index]) ~= ARGV[index] then
        return {limit and 'STORAGE_MISMATCH' or 'STALE'}
    end
end
-- 首写已经关闭桶时仍可能缺少完成事件或回收索引，不能按当前状态猜测动作完成。
if redis.call('HEXISTS', root, 'nativeCreationTimeoutPendingAt') == 1 then
    return {'UNSETTLED'}
end
if field('state', 16) ~= 'CREATING' then
    return {limit and 'STORAGE_MISMATCH' or 'STALE'}
end
-- 原 Go 创建已经持有独立准备、提交或取消账时，保留其原协调入口。
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'CONTRACT'}
    end
end
for i, expected in ipairs({'zset', 'stream', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[i + 1]).ok
    if actual ~= expected and (i == 1 or actual ~= 'none') then
        return {'STORAGE_MISMATCH'}
    end
end
local score = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if score ~= integer(ARGV[7]) then
    return {'STALE'}
end
local created = integer(field('createdAt', 16))
local deadline = integer(field('createDeadlineAt', 16))
local nextWatch = integer(field('nextWatchAt', 16))
local total = integer(field('shardTotal', 16))
local built = integer(field('createdShardCount', 16))
if not created or created <= 0 or not deadline or deadline <= created or nextWatch ~= deadline or score ~= deadline
        or not total or total <= 0 or total > 1024 or not built or built > total
        or field('deliveryCursor', 16) ~= '0' or redis.call('ZSCORE', gc, ARGV[1]) then
    return {'STORAGE_MISMATCH'}
end
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if field(name, 16) ~= '0' then
        return {'STORAGE_MISMATCH'}
    end
end
for _, name in ipairs({'committedAt', 'finishedAt', 'expireAt', 'reconciledAt', 'errorType', 'resultCode'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'STORAGE_MISMATCH'}
    end
end
local observedAt, retention = integer(ARGV[8]), integer(ARGV[9])
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not observedAt or not retention or retention <= 0 or not seconds or seconds < 0 or seconds % 1 ~= 0
        or seconds > math.floor(maximum / 1000) or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < deadline or now < observedAt or now > maximum - retention then
    return {'CLOCK_MISMATCH'}
end
for _, key in ipairs(KEYS) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl ~= -2 and ttl <= retention then
        return {'STORAGE_MISMATCH'}
    end
end
local nowText, expiry = string.format('%.0f', now), string.format('%.0f', now + retention)
-- 先关闭原生提交及分片执行入口。索引和事件都成功后才清除未决标记，避免失去回执时重复发布。
redis.call('HSET', root, 'state', 'FAILED', 'finishedAt', nowText, 'expireAt', expiry,
    'errorType', 'FANOUT_CREATE_TIMEOUT', 'resultCode', 'FAILED', 'nativeCreationTimeoutPendingAt', nowText)
redis.call('ZADD', watch, nowText, ARGV[1])
redis.call('ZADD', gc, expiry, ARGV[1])
local event = redis.call('XADD', completion, 'MAXLEN', '~', 100000, '*', 'event', 'FANOUT_COMPLETED',
    'fanoutId', ARGV[1], 'rootRunId', ARGV[2], 'state', 'FAILED', 'errorType', 'FANOUT_CREATE_TIMEOUT')
redis.call('HDEL', root, 'nativeCreationTimeoutPendingAt')
return {'OK', nowText, expiry, event}
