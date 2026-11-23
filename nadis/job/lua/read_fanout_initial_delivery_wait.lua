-- 业务作用：确认同一普通根的创建交接或等待证据，为中断首投提供只读跨槽材料。
-- KEYS：普通 Run、等待索引、单活记录、任务定义、fence、租约索引。
-- ARGV：原 Run、任务、来源、attempt、Fanout 批次、快照、总数、准备与提交佐证、原等待窗口、读取用途、原创建者和创建截止。
-- 返回：固定等待截止、原fence和当前 Redis 时刻，首批恢复或提交交接同时返回原普通定义坐标；证据不成立时明确拒绝。不转换状态、发任务或延长等待。
local maximum = 9007199254740991
local oversized = false

-- field 业务作用：只读取本次普通根等待所需的控制字段，异常大小不能进入判定。
-- 参数说明：
-- - key：原普通槽中的控制记录。
-- - name：固定字段或原任务所属的单活位置。
-- - limit：该字段最大字节数。
-- 返回：有界原字段或 nil。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：限制当前等待坐标和 fence 在持久精确整数域。
-- 参数说明：
-- - text：规范十进制时间或控制字段。
-- 返回：非负精确值；失效或超限为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

local purpose = ARGV[15]
if #KEYS ~= 6 or #ARGV ~= 17 or (purpose ~= 'observe' and purpose ~= 'proof'
        and purpose ~= 'prepare' and purpose ~= 'handoff') then
    return {'RECORD'}
end
local run, waiting, running, definition, fences, leases = unpack(KEYS)
for index, expected in ipairs({'hash', 'zset', 'hash', 'hash', 'hash', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual == 'none' and (index == 1 or index == 4) then
        return {'STALE'}
    end
    if actual ~= expected and (actual ~= 'none' or (index ~= 3 and index ~= 6)) then
        return {'RECORD'}
    end
end
local runState = field(run, 'state', 32)
local creating = runState == 'FANOUT_CREATING'
if runState ~= 'WAITING_CHILDREN' and (not creating or (purpose ~= 'prepare' and purpose ~= 'handoff')) then
    return {oversized and 'RECORD' or 'STALE'}
end
local names = {'runId', 'jobName', 'schedulerQualifier', 'attempt', 'fanoutId', 'snapshotId', 'shardTotal', 'fanoutIntentDigest'}
for index, name in ipairs(names) do
    if field(run, name, #ARGV[index]) ~= ARGV[index] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
if creating and purpose == 'prepare' then
    -- 首投入口仅交付恢复交接的提示，普通槽尚未保存等待证据时不得发分片。
    return {'HANDOFF'}
end
local committed, duration = integer(ARGV[10]), integer(ARGV[12])
local drift, bucketAt, createAt = integer(ARGV[13]), integer(ARGV[14]), integer(ARGV[17])
if not committed or committed <= 0 or not duration or duration <= 0 or committed > maximum - duration
        or not drift or not bucketAt or not createAt or committed >= createAt
        or field(run, 'createDeadlineAt', #ARGV[17]) ~= ARGV[17] then
    return {'RECORD'}
end
local deadline = committed + duration
local intent = field(run, 'fanoutWaitingIntentDigest', 64)
local waitingScore = deadline
local owner = ''
if creating then
    -- 原交接一旦出现部分等待字段，保留未决责任；重复转换不能填补未确认的旧写。
    for _, name in ipairs({'fanoutWaitingIntentDigest', 'fanoutCommitIntentDigest', 'fanoutCommittedAt',
            'fanoutCompletionId', 'waitDeadlineAt'}) do
        if redis.call('HEXISTS', run, name) == 1 then
            return {'UNSETTLED'}
        end
    end
    intent, waitingScore, owner = '', createAt, ARGV[16]
else
    if field(run, 'fanoutCommitIntentDigest', #ARGV[9]) ~= ARGV[9]
            or field(run, 'fanoutCommittedAt', #ARGV[10]) ~= ARGV[10]
            or field(run, 'fanoutCompletionId', #ARGV[11]) ~= ARGV[11] then
        return {oversized and 'RECORD' or 'STALE'}
    end
    if not intent or #intent ~= 64 or not string.match(intent, '^[0-9a-f]+$')
            or integer(field(run, 'waitDeadlineAt', 16)) ~= deadline then
        return {'RECORD'}
    end
end
local token = integer(field(run, 'attemptToken', 16))
local priorLease = integer(field(run, 'leaseUntil', 16))
local fence = integer(field(fences, ARGV[2], 16))
local runRevision = integer(field(run, 'definitionRevision', 16))
local jobRevision = integer(field(definition, 'definitionRevision', 16))
local deletedText = field(definition, 'deletedRevision', 16)
local deleted = deletedText == '-1' and -1 or (deletedText and integer(deletedText) or -1)
local state = field(definition, 'state', 16)
local cancelText = field(run, 'cancelRequestedAt', 16)
local cancel = cancelText and integer(cancelText) or 0
if oversized or not token or token <= 0 or not priorLease or priorLease <= 0 or not fence or fence < token
        or (deletedText and deletedText ~= '-1' and not integer(deletedText))
        or not runRevision or runRevision <= 0 or not jobRevision or jobRevision < runRevision
        or (cancelText and not integer(cancelText))
        or field(run, 'rootAttempt', 16) ~= ARGV[4] or field(run, 'owner', #owner) ~= owner
        or field(definition, 'jobName', #ARGV[2]) ~= ARGV[2] or field(definition, 'schedulerQualifier', #ARGV[3]) ~= ARGV[3]
        or tonumber(redis.call('ZSCORE', waiting, ARGV[1])) ~= waitingScore or redis.call('ZSCORE', leases, ARGV[1]) then
    return {'RECORD'}
end
if state == 'DELETED' or deleted >= runRevision or cancel > 0 then
    return {'STALE'}
end
if state ~= 'ENABLED' and state ~= 'PAUSED' and state ~= 'DISABLED' and state ~= 'CONFLICT' then
    return {'RECORD'}
end
local concurrency = field(run, 'concurrency', 23)
if not concurrency and jobRevision == runRevision then
    concurrency = field(definition, 'concurrency', 23)
end
local occupied = field(running, ARGV[2], 32)
-- 已移交普通执行权的串行根仍应拥有原槽，避免在切换等待索引时覆盖其它运行者。
if occupied and (#occupied ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {'RECORD'}
end
-- 定义已更新且原并发模式只保留在准备摘要时，实际投递必须还原原模式并通过完整普通槽证明。
if ((concurrency or purpose == 'observe') and concurrency ~= 'PARALLEL'
        and concurrency ~= 'SERIAL_QUEUE' and concurrency ~= 'DISCARD_IF_RUNNING')
        or (concurrency == 'PARALLEL' and occupied == ARGV[1])
        or ((concurrency == 'SERIAL_QUEUE' or concurrency == 'DISCARD_IF_RUNNING') and occupied ~= ARGV[1]) or oversized then
    return {'RECORD'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or bucketAt - now > drift then
    return {'RECORD'}
end
-- 已跨越原等待窗口就保留到期责任，不能借跨槽读取延长期限。
if now >= deadline then
    return {'STALE'}
end
for _, key in ipairs({run, waiting}) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl <= deadline - now then
        return {'RECORD'}
    end
end
local reply = {'OK', string.format('%.0f', now), string.format('%.0f', deadline), string.format('%.0f', token), intent}
if purpose == 'prepare' or purpose == 'handoff' then
    local worker = field(run, 'workerName', 128)
    local contract = field(run, 'contractRevision', 16)
    local schema = field(run, 'schemaId', 1024)
    local codec = field(run, 'wireCodec', 8)
    if oversized or not worker or not integer(contract) or not schema or not codec then
        return {'RECORD'}
    end
    reply[6], reply[7], reply[8] = worker, string.format('%.0f', runRevision), contract
    reply[9], reply[10], reply[11] = schema, codec, occupied or ''
end
return reply
