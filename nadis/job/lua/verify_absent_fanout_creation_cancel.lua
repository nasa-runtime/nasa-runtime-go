-- 业务作用：在原普通根创建等待中只读复验整桶缺席取消依据，允许原截止届满，不重新开放创建或普通完成权威。
-- KEYS前四项为run、leases、waiting、definition，后两项为running与fences。
-- ARGV前十八项为原冻结准备合同，第十九项为同一完整回执保留的普通根创建截止。
-- 返回OK及当前时刻/原截止，或固定拒绝；本脚本只读，不授予普通执行权。
local maxInteger = 9007199254740991
local failure

-- text 业务作用：只读取原子门禁所需的有限控制字段，阻止异常HASH字段扩张准备工作。
-- 参数说明：
-- - key：已核对类型的固定HASH。
-- - field：根控制字段或固定任务槽字段。
-- - limit：允许读取的字节上限。
-- 返回：文本或缺席nil；超限记录LIMIT，不读取正文或继续写入。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, field) or nil
end

-- number 业务作用：让准备门禁只依赖共同精确整数，禁止缺席或歧义数字变成有效权威。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - field：本次控制数字字段。
-- - absent：允许缺席时的明确缺省，nil表示必须存在。
-- 返回：规范非负整数，deletedRevision另允许-1；非法文本记录STORAGE_MISMATCH。
local function number(key, field, absent)
    local value = text(key, field, 16)
    if failure then
        return 0
    end
    if not value then
        if absent == nil then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return absent
    end
    if field == 'deletedRevision' and value == '-1' then
        return -1
    end
    local parsed = tonumber(value)
    if not parsed or parsed > maxInteger or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    return parsed
end

local expectedTypes = {'hash', 'zset', 'zset', 'hash', 'hash', 'hash'}
local runType
-- 全部证明坐标先复验类型，损坏索引不能成为跨槽取消屏障的依据。
for index, expected in ipairs(expectedTypes) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        runType = actual
    end
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
end
if runType == 'none' then
    return {'STATE_MISMATCH'}
end
local state = text(KEYS[1], 'state', 32)
if failure then
    return {failure}
end
if not state then
    return {'STORAGE_MISMATCH'}
end
-- 根必须仍处创建等待，历史确认不能把已完成、已取消或后续阶段重新开放。
if state ~= 'FANOUT_CREATING' then
    return {'STATE_MISMATCH'}
end
local runID = text(KEYS[1], 'runId', 32)
local jobName = text(KEYS[1], 'jobName', 128)
local worker = text(KEYS[1], 'workerName', 128)
local source = text(KEYS[1], 'schedulerQualifier', 128)
local definitionSource = text(KEYS[4], 'schedulerQualifier', 128)
local definitionName = text(KEYS[4], 'jobName', 128)
local owner = text(KEYS[1], 'owner', 386)
local token = text(KEYS[1], 'attemptToken', 16)
local revision = text(KEYS[1], 'definitionRevision', 16)
local contract = text(KEYS[1], 'contractRevision', 16)
local schema = text(KEYS[1], 'schemaId', 1024)
local codec = text(KEYS[1], 'wireCodec', 8)
local protocol = number(KEYS[1], 'protocolVersion', nil)
local attempt = number(KEYS[1], 'attempt', nil)
local lease = number(KEYS[1], 'leaseUntil', nil)
local fence = number(KEYS[6], ARGV[9], nil)
local currentRevision = number(KEYS[4], 'definitionRevision', nil)
local deletedRevision = number(KEYS[4], 'deletedRevision', -1)
local cancelled = number(KEYS[1], 'cancelRequestedAt', 0)
local jobState = text(KEYS[4], 'state', 32)
if failure then
    return {failure}
end
-- 固定键中的共享身份与原普通声明必须同时成立，错误来源或合同不能授予跨槽取消权威。
if runID ~= ARGV[1] or jobName ~= ARGV[9] or worker ~= ARGV[10]
        or source ~= ARGV[11] or definitionSource ~= ARGV[11] or definitionName ~= ARGV[9]
        or protocol <= 0 or protocol > tonumber(ARGV[12]) or revision ~= ARGV[13]
        or contract ~= ARGV[14] or schema ~= ARGV[15] or not codec or codec == ''
        or not string.find(',' .. ARGV[16] .. ',', ',' .. codec .. ',', 1, true) then
    return {'IDENTITY_MISMATCH'}
end
-- 已准备的根也须沿原owner和token确认，不能凭同批次标识认领另一条完成权威。
if owner ~= ARGV[2] or token ~= ARGV[3] then
    return {'STALE_OWNER'}
end
if attempt <= 0 or lease <= 0 or currentRevision <= 0
        or not jobState or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED'
        and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
    return {'STORAGE_MISMATCH'}
end
if attempt > 2147483647 then
    return {'LIMIT'}
end
-- 批次身份使用的attempt必须仍是当前attempt，定义历史回退也不能成为取消屏障依据。
if attempt ~= tonumber(ARGV[8]) or currentRevision < tonumber(ARGV[13]) then
    return {'IDENTITY_MISMATCH'}
end
-- 持久fence回退时不能以准备意图消除旧token的冲突，保留原记录等待明确处理。
if fence < tonumber(ARGV[3]) then
    return {'FENCING_REGRESSION'}
end
-- 删除或已有取消信号不阻止保护屏障；本查询不决定普通根结果，显式结果政策仍由后续收尾复验。
local occupied = text(KEYS[5], ARGV[9], 32)
if failure then
    return {failure}
end
if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {'IDENTITY_MISMATCH'}
end
-- 准备不释放串行排他槽，只有当前Run仍持槽时才能交给后续跨槽收敛。
if ARGV[17] == 'PARALLEL' then
    if occupied == ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
elseif ARGV[17] == 'SERIAL_QUEUE' or ARGV[17] == 'DISCARD_IF_RUNNING' then
    if occupied ~= ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
else
    return {'IDENTITY_MISMATCH'}
end
-- 只采用完整服务端时刻观察原控制责任，非法时间不能交付跨槽取消依据。
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maxInteger then
    return {'CLOCK_MISMATCH'}
end
local score = redis.call('ZSCORE', KEYS[2], ARGV[1])
local waiting = tonumber(redis.call('ZSCORE', KEYS[3], ARGV[1]))
local retention = redis.call('PTTL', KEYS[1])
if state == 'FANOUT_CREATING' then
    local fanout = text(KEYS[1], 'fanoutId', 32)
    local snapshot = text(KEYS[1], 'snapshotId', 32)
    local rootAttempt = number(KEYS[1], 'rootAttempt', nil)
    local total = number(KEYS[1], 'shardTotal', nil)
    local deadline = number(KEYS[1], 'createDeadlineAt', nil)
    local digest = text(KEYS[1], 'fanoutIntentDigest', 64)
    if failure then
        return {failure}
    end
    -- 只有完整冻结材料相同才采用既有意图，不凭FanoutID补全缺失证据或改写目标合同。
    if fanout ~= ARGV[4] or snapshot ~= ARGV[5] or rootAttempt ~= attempt
            or total ~= tonumber(ARGV[6]) or digest ~= ARGV[18] then
        return {'INTENT_MISMATCH'}
    end
    -- 只有HASH、已撤普通租约及原等待索引全部一致才可采用，不用重复准备补偿半完成发布。
    if deadline <= 0 or score or not waiting or waiting ~= deadline then
        return {'STORAGE_MISMATCH'}
    end
    -- 跨槽前复验原截止，完整历史确认不能通过新查询或旧等待索引取得第二个创建窗口。
    if deadline ~= tonumber(ARGV[19]) then
        return {'INTENT_MISMATCH'}
    end
    -- 取消只关闭原创建意图，不借已届满或仍存活的原截止取得另一份创建窗口。
    for _, name in ipairs({'fanoutWaitingIntentDigest', 'fanoutCommitIntentDigest', 'fanoutCommittedAt', 'fanoutCompletionId', 'waitDeadlineAt'}) do
        if redis.call('HEXISTS', KEYS[1], name) ~= 0 then
            return {'INTENT_MISMATCH'}
        end
    end
    if retention ~= -1 and (retention <= 0 or retention <= math.max(0, deadline - now)) then
        return {'RETENTION_LIMIT'}
    end
    return {'OK', string.format('%.0f', now), string.format('%.0f', deadline)}
end
