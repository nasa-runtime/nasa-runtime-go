-- 业务作用：核对原生普通根的子任务等待，或为已提交且仍持有创建责任的原尝试建立等待。
-- KEYS：普通 Run、等待索引、单活记录、定义、fence、租约索引。
-- ARGV：原 Run 与 Fanout 关联坐标、等待上限、时钟漂移、同桶观察时刻、原执行器、操作方式与预算。
-- 返回：当前时刻与固定等待截止，或待交接、未决或拒绝。删除、取消或失权后不能开放等待。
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

if #KEYS ~= 6 or #ARGV ~= 13 then
    return {'RECORD'}
end
local mode = ARGV[12]
if mode ~= 'probe' and mode ~= 'inspect' and mode ~= 'handoff' then
    return {'RECORD'}
end
local run, waiting, running, definition, fences, leases = unpack(KEYS)
-- 完整首投通常已经交接。只有当前普通根仍持有同一原生创建身份才需要回读原桶全部前缀。
if mode == 'probe' then
    local kind = redis.call('TYPE', run).ok
    if kind == 'none' then
        return {'SKIP'}
    end
    if kind ~= 'hash' then
        return {'RECORD'}
    end
    local matches = field(run, 'state', 32) == 'FANOUT_CREATING'
        and field(run, 'runId', #ARGV[1]) == ARGV[1] and field(run, 'jobName', #ARGV[2]) == ARGV[2]
        and field(run, 'schedulerQualifier', #ARGV[3]) == ARGV[3] and field(run, 'rootAttempt', #ARGV[4]) == ARGV[4]
        and field(run, 'fanoutId', #ARGV[5]) == ARGV[5] and field(run, 'shardTotal', #ARGV[7]) == ARGV[7]
    if oversized then
        return {'RECORD'}
    end
    if matches and redis.call('HEXISTS', run, 'fanoutIntentDigest') == 0 then
        return {'HANDOFF'}
    end
    return {'SKIP'}
end
for i, expected in ipairs({'hash', 'zset', 'hash', 'hash', 'hash', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[i]).ok
    if actual == 'none' and (i == 1 or i == 4) then
        return {'STALE'}
    end
    if actual ~= expected and (actual ~= 'none' or (i ~= 2 and i ~= 3 and i ~= 6)) then
        return {'RECORD'}
    end
end
local current = field(run, 'state', 32)
local creating = current == 'FANOUT_CREATING'
if current ~= 'WAITING_CHILDREN' and not creating then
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
local waitText = field(run, 'waitDeadlineAt', 16)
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
if not createdDeadline or createdDeadline < 1 or not token or token < 1 or not fence or fence < token
        or not runRevision or runRevision < 1 or not revision or revision < runRevision or not deleted or not cancel
        or field(run, 'attempt', 16) ~= ARGV[4]
        or field(definition, 'jobName', #ARGV[2]) ~= ARGV[2] or field(definition, 'schedulerQualifier', #ARGV[3]) ~= ARGV[3]
        or redis.call('ZSCORE', leases, ARGV[1]) or oversized then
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
local owner = field(run, 'owner', 386)
if not owner or oversized then
    return {'RECORD'}
end
-- 只采用同一个原尝试，已变更 owner 的普通创建记录仍由现有责任方处理。
if creating and owner ~= ARGV[11] then
    return {'STALE'}
end
local deadline = integer(waitText)
local score = tonumber(redis.call('ZSCORE', waiting, ARGV[1]))
-- 转换可能在移动索引或写入等待字段后中断；不从不一致的普通记录推断完整等待。
if (creating and (waitText or score ~= createdDeadline))
        or (not creating and deadline and deadline > 0 and score ~= deadline) then
    return {'UNSETTLED'}
end
if not creating and (owner ~= '' or not deadline or deadline <= 0) then
    return {'RECORD'}
end
local duration, drift, bucketAt, budget = integer(ARGV[8]), integer(ARGV[9]), integer(ARGV[10]), integer(ARGV[13])
local stamp = redis.call('TIME')
-- 按时间数值核验两槽时序，兼容后端的 TIME 标量表示不改变普通根的截止。
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not duration or duration <= 0 or not drift or not bucketAt or not budget or budget <= 0 or budget > 30000
        or not seconds or seconds < 0 or seconds % 1 ~= 0
        or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or bucketAt - now > drift or now - bucketAt > budget + drift then
    return {'RECORD'}
end
if creating then
    if mode == 'inspect' then
        return {'HANDOFF'}
    end
    -- 原桶已合法提交，普通创建截止仅用于对账。真实普通等待从本次转换开始计时。
    if now > maximum - duration then
        return {'RECORD'}
    end
    deadline = now + duration
elseif deadline - now > duration + drift then
    return {'RECORD'}
end
-- 已建立的普通等待到期时保留退出责任，采用路径不得重开原窗口。
if now >= deadline then
    return {'STALE'}
end
for _, key in ipairs({run, waiting}) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl <= deadline - now then
        return {'RECORD'}
    end
end
local code = 'OK'
if creating then
    -- 先持久化真实等待索引，最后才清空 owner 并开放等待。串行槽和普通完成记录保持原责任。
    redis.call('ZADD', waiting, deadline, ARGV[1])
    redis.call('HSET', run, 'state', 'WAITING_CHILDREN', 'owner', '', 'waitDeadlineAt', string.format('%.0f', deadline))
elseif mode == 'handoff' then
    code = 'ADOPTED'
end
return {code, string.format('%.0f', now), string.format('%.0f', deadline)}
