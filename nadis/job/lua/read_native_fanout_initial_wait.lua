-- 业务作用：只读核对原生普通根的子任务等待和固定截止，保留实际写入的等待窗口。
-- KEYS：普通 Run、等待索引、单活记录、定义、fence、租约索引。
-- ARGV：原 Run 与 Fanout 关联坐标、等待上限、时钟漂移和同桶观察时刻。
-- 返回：当前时刻与原等待截止。普通根退出、删除、取消或索引不匹配时拒绝。
local maximum = 9007199254740991
local oversized = false

-- field 业务作用：在核对普通槽状态时限制持久字段大小。
-- 参数说明：
-- - key：同槽的原控制记录。
-- - name：固定字段名或原任务的单活标识。
-- - limit：该字段的字节上限。
-- 返回：原字段或 nil，超量先记录拒绝。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：规范解析用于原截止、修订与 fence 的持久共同整数。
-- 参数说明：
-- - value：最长十六字节的十进制文本。
-- 返回：非负精确值，超出范围或不存在时为 nil。
local function integer(value)
    if type(value) ~= 'string' or #value > 16 or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if not number or number > maximum then
        return nil
    end
    return number
end

if #KEYS ~= 6 or #ARGV ~= 10 then
    return {'RECORD'}
end
local run, waiting, running, definition, fences, leases = unpack(KEYS)
for i, expected in ipairs({'hash', 'zset', 'hash', 'hash', 'hash', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[i]).ok
    if actual == 'none' and (i == 1 or i == 4) then
        return {'STALE'}
    end
    if actual ~= expected and (actual ~= 'none' or (i ~= 3 and i ~= 6)) then
        return {'RECORD'}
    end
end
if field(run, 'state', 32) ~= 'WAITING_CHILDREN' then
    return {oversized and 'RECORD' or 'STALE'}
end
-- 两槽必须使用同一种等待合同，已有接续记录必须按其原提交证据处理。
if redis.call('HEXISTS', run, 'fanoutIntentDigest') == 1
        or redis.call('HEXISTS', run, 'fanoutWaitingIntentDigest') == 1
        or redis.call('HEXISTS', run, 'fanoutCommitIntentDigest') == 1 then
    return {'CONTRACT'}
end
local names = {'runId', 'jobName', 'schedulerQualifier', 'rootAttempt', 'fanoutId', 'snapshotId', 'shardTotal'}
for i, name in ipairs(names) do
    if field(run, name, #ARGV[i]) ~= ARGV[i] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
local deadline = integer(field(run, 'waitDeadlineAt', 16))
local createdDeadline = integer(field(run, 'createDeadlineAt', 16))
local token = integer(field(run, 'attemptToken', 16))
local fence = integer(field(fences, ARGV[2], 16))
local runRevision = integer(field(run, 'definitionRevision', 16))
local revision = integer(field(definition, 'definitionRevision', 16))
local deletedText = field(definition, 'deletedRevision', 16)
local deleted = (not deletedText or deletedText == '-1') and -1 or integer(deletedText)
local cancelText = field(run, 'cancelRequestedAt', 16)
local cancel = not cancelText and 0 or integer(cancelText)
local state = field(definition, 'state', 32)
if not deadline or not createdDeadline or createdDeadline < 1 or not token or token < 1 or not fence or fence < token
        or not runRevision or runRevision < 1 or not revision or revision < runRevision or not deleted or not cancel
        or field(run, 'attempt', 16) ~= ARGV[4] or field(run, 'owner', 0) ~= ''
        or field(definition, 'jobName', #ARGV[2]) ~= ARGV[2] or field(definition, 'schedulerQualifier', #ARGV[3]) ~= ARGV[3]
        or tonumber(redis.call('ZSCORE', waiting, ARGV[1])) ~= deadline or redis.call('ZSCORE', leases, ARGV[1]) or oversized then
    return {'RECORD'}
end
if state == 'DELETED' or deleted >= runRevision or cancel > 0 then
    return {'STALE'}
end
if state ~= 'ENABLED' and state ~= 'PAUSED' and state ~= 'DISABLED' and state ~= 'CONFLICT' then
    return {'RECORD'}
end
local concurrency = field(run, 'concurrency', 23)
if not concurrency and revision == runRevision then
    concurrency = field(definition, 'concurrency', 23)
end
local occupied = field(running, ARGV[2], 32)
-- 保留原普通根的单活责任；缺失的原并发合同不能由当前定义猜测。
if (concurrency ~= 'PARALLEL' and concurrency ~= 'SERIAL_QUEUE' and concurrency ~= 'DISCARD_IF_RUNNING')
        or (occupied and (#occupied ~= 32 or not string.match(occupied, '^[0-9a-f]+$')))
        or ((concurrency == 'PARALLEL') == (occupied == ARGV[1])) or oversized then
    return {'RECORD'}
end
local duration, drift, bucketAt = integer(ARGV[8]), integer(ARGV[9]), integer(ARGV[10])
local stamp = redis.call('TIME')
-- 按时间数值核验两槽时序，兼容后端的 TIME 标量表示不改变普通根的截止。
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not duration or duration <= 0 or not drift or not bucketAt or not seconds or seconds < 0 or seconds % 1 ~= 0
        or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or bucketAt - now > drift or deadline - now > duration + drift then
    return {'RECORD'}
end
-- 普通根已经到期时保留原退出责任，不从读时刻重开窗口。
if now >= deadline then
    return {'STALE'}
end
for _, key in ipairs({run, waiting}) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl <= deadline - now then
        return {'RECORD'}
    end
end
return {'OK', string.format('%.0f', now), string.format('%.0f', deadline)}
