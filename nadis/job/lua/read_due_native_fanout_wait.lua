-- 业务作用：从普通槽确认原生创建或子任务等待到期，并在删除收敛时核对当前删除 fence。
-- KEYS：Run、waiting、leases、running、fences、定义、visible、waitq，可附 reaping。ARGV：原尝试、观察时刻和收敛原因。
-- 返回：原分片数及普通时刻，或确定退出、独立合同及原记录拒绝。全程保留普通创建责任。
local maximum = 9007199254740991
local run, waiting, leases, running, fences, definition, visible, queue = unpack(KEYS)
local oversized = false

-- field 业务作用：限制普通创建证据读取，损坏字段不能扩大到期协调工作。
-- 参数说明：
-- - key：已经核对类型的普通槽 HASH。
-- - name：固定控制字段。
-- - bytes：允许读取的字段字节数。
-- 返回：有界字段或 nil；超量先登记拒绝。
local function field(key, name, bytes)
    if redis.call('HSTRLEN', key, name) > bytes then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：保证截止、普通 fence 与原尝试全部使用共同精确整数。
-- 参数说明：
-- - value：规范数字文本。
-- 返回：精确非负数或 nil。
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

local deleting = #KEYS == 9 and #ARGV == 13 and ARGV[13] == 'JOB_DELETED'
if not deleting and (#KEYS ~= 8 or #ARGV ~= 12) then
    return {'RECORD'}
end
local creating = ARGV[11] == 'FANOUT_CREATING'
if (not creating and ARGV[11] ~= 'WAITING_CHILDREN') or (creating and ARGV[8] == '') or (not creating and ARGV[8] ~= '') then
    return {'RECORD'}
end
for i, expected in ipairs({'hash', 'zset', 'zset', 'hash', 'hash', 'hash', 'zset', 'zset'}) do
    local kind = redis.call('TYPE', KEYS[i]).ok
    if (i == 1 or i == 2) and kind == 'none' then
        return {'STALE'}
    end
    if kind ~= expected and (kind ~= 'none' or i == 5 or i == 6) then
        return {'RECORD'}
    end
end
if field(run, 'state', 32) ~= ARGV[11] then
    return {oversized and 'RECORD' or 'STALE'}
end
for _, name in ipairs({'fanoutIntentDigest', 'fanoutWaitingIntentDigest', 'fanoutCommitIntentDigest', 'fanoutRootCancelIntentDigest'}) do
    if redis.call('HEXISTS', run, name) == 1 then
        return {'CONTRACT'}
    end
end
if deleting and (redis.call('HEXISTS', run, 'fanoutCommittedAt') == 1 or redis.call('HEXISTS', run, 'fanoutCompletionId') == 1) then
    -- 独立提交材料并未交给原生删除协调，避免覆盖当前仍可能存在的签名责任。
    return {'CONTRACT'}
end
local names = {'runId', 'jobName', 'schedulerQualifier', 'fanoutId', 'snapshotId', 'rootAttempt', 'attemptToken', 'owner'}
for i, name in ipairs(names) do
    if field(run, name, #ARGV[i]) ~= ARGV[i] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
local cutoff = field(run, creating and 'createDeadlineAt' or 'waitDeadlineAt', deleting and 16 or #ARGV[9])
if not deleting and cutoff ~= ARGV[9] then
    return {oversized and 'RECORD' or 'STALE'}
end
local due, token = integer(cutoff), integer(ARGV[7])
local observed = integer(ARGV[10])
local count = integer(field(run, 'shardTotal', 16))
local fence = integer(field(fences, ARGV[2], 16))
local runRevision = integer(field(run, 'definitionRevision', 16))
local revision = integer(field(definition, 'definitionRevision', 16))
local occupied = field(running, ARGV[2], 32)
local created = integer(ARGV[12])
if not count or count < 1 or count > 1024 or not due or due <= 0 or not observed or (not deleting and observed < due)
        or not token or token <= 0
        or not fence or fence < token or (occupied == ARGV[1] and fence ~= token)
        or not runRevision or runRevision <= 0 or not revision or revision < runRevision
        or field(run, 'attempt', 16) ~= ARGV[6] or field(definition, 'jobName', #ARGV[2]) ~= ARGV[2]
        or field(definition, 'schedulerQualifier', #ARGV[3]) ~= ARGV[3]
        or redis.call('ZSCORE', leases, ARGV[1]) or redis.call('ZSCORE', visible, ARGV[1])
        or redis.call('ZSCORE', queue, ARGV[1]) or (creating and redis.call('HEXISTS', run, 'waitDeadlineAt') == 1)
        or not created or created <= 0 or field(run, 'createDeadlineAt', 16) ~= ARGV[12] or oversized then
    return {'RECORD'}
end
if tonumber(redis.call('ZSCORE', waiting, ARGV[1])) ~= due then
    return {'STALE'}
end
-- 两条扫描路径读取同一份删除修订，重新登记不能把旧尝试交回普通超时处理。
local definitionState = field(definition, 'state', 32)
local deletedText = field(definition, 'deletedRevision', 16) or '-1'
local deletedRevision = deletedText == '-1' and -1 or integer(deletedText)
if oversized or not deletedRevision or deletedRevision > revision
        or (definitionState ~= 'DELETED' and definitionState ~= 'ENABLED' and definitionState ~= 'DISABLED'
            and definitionState ~= 'PAUSED' and definitionState ~= 'CONFLICT') then
    return {'RECORD'}
end
local fenced = definitionState == 'DELETED' or runRevision <= deletedRevision
if deleting then
    -- 删除入口还须持有同名任务的清理责任，缺失索引时不得关闭桶。
    local reapingKind = redis.call('TYPE', KEYS[9]).ok
    if reapingKind ~= 'set' and reapingKind ~= 'none' then
        return {'RECORD'}
    end
    if not fenced or reapingKind == 'none' or redis.call('SISMEMBER', KEYS[9], ARGV[2]) == 0 then
        return {'STALE'}
    end
elseif fenced then
    -- 原修订已由删除流程接管，保留等待索引及缺桶状态，让删除方写入对应原因。
    return {'STALE'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
-- 原截止已到才可转移普通删除责任。早到或时钟回退不会关闭桶。
if now < observed or now > maximum then
    return {'RECORD'}
end
if deleting then
    if now < due then
        return {'STALE'}
    end
    return {'OK', string.format('%.0f', count), string.format('%.0f', now), cutoff}
end
return {'OK', string.format('%.0f', count), string.format('%.0f', now)}
