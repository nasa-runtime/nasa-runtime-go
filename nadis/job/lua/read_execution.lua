-- 业务作用：在同一原子读取内复验普通attempt权威与冻结合同，再交付同份有界执行控制字段及参数载荷。
-- KEYS为Run、leases、running、fences、当前定义；ARGV为Run/任务/Worker/owner/token/attempt、来源/协议、定义/合同修订、schema/codecs、并发类别、Base64及总预算。
-- 返回单项固定拒绝，或十六字段及服务端时刻；定时缺参额外交付原触发类型，用于复算 Run 身份。
local maxInteger = 9007199254740991
local failure

-- text 业务作用：将身份及权威裁决限制在固定控制文本，载荷仅在全部门禁通过后读取。
-- 参数说明：
-- - key：已确认类型的同槽HASH。
-- - field：固定字段或原任务槽。
-- - limit：该控制字段最大字节数。
-- 返回：文本或缺席nil；超量记录LIMIT，禁止交付部分执行材料。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, field) or nil
end

-- number 业务作用：只让规范共同精确整数参与执行权威及合同关系裁决。
-- 参数说明：
-- - key：固定同槽HASH。
-- - field：必需控制字段或任务fence。
-- - absent：可选字段的明确缺省，nil表示必须存在。
-- 返回：非负精确整数，deletedRevision另允许-1；缺席或非法材料记录STORAGE_MISMATCH。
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

-- 坐标类型先成立才能解释权威，错误类型不能被当作缺席或借旧字段交付业务材料。
local kinds = {'hash', 'zset', 'hash', 'hash', 'hash'}
for index, expected in ipairs(kinds) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
    if index == 1 and actual == 'none' then
        return {'NOT_RUNNING'}
    end
end
local fields = {
    'runId', 'jobName', 'workerName', 'logicalFireAt', 'triggeredAt', 'attempt',
    'attemptToken', 'owner', 'leaseUntil', 'definitionRevision', 'contractRevision',
    'schemaId', 'wireCodec', 'parameterPayload', 'protocolVersion', 'schedulerQualifier'
}
local limits = {32, 128, 128, 16, 16, 16, 16, 386, 16, 16, 16, 1024, 8, tonumber(ARGV[14]), 16, 128}
local total = 0
-- 控制字段和编码载荷的长度在HMGET同一原子段预检，后续不能读到超过本profile预算的新正文。
for index, field in ipairs(fields) do
    local size = redis.call('HSTRLEN', KEYS[1], field)
    if size > limits[index] or size > tonumber(ARGV[15]) - total then
        return {'LIMIT'}
    end
    total = total + size
end
local state = text(KEYS[1], 'state', 32)
local source = text(KEYS[1], 'schedulerQualifier', 128)
local definitionSource = text(KEYS[5], 'schedulerQualifier', 128)
local runID = text(KEYS[1], 'runId', 32)
local jobName = text(KEYS[1], 'jobName', 128)
local worker = text(KEYS[1], 'workerName', 128)
local protocol = number(KEYS[1], 'protocolVersion', nil)
local fanout = text(KEYS[1], 'fanoutId', 32)
local snapshot = text(KEYS[1], 'snapshotId', 32)
local rootAttempt = text(KEYS[1], 'rootAttempt', 16)
local createDeadline = text(KEYS[1], 'createDeadlineAt', 16)
if failure then
    return {failure}
end
-- 异域、另一任务或Fanout记录不能沿普通attempt入口取得业务上下文。
if source ~= ARGV[7] or definitionSource ~= ARGV[7] or runID ~= ARGV[1] or jobName ~= ARGV[2]
        or worker ~= ARGV[3] or protocol > tonumber(ARGV[8])
        or fanout and fanout ~= '' or snapshot and snapshot ~= ''
        or rootAttempt and rootAttempt ~= '' and rootAttempt ~= '0'
        or createDeadline and createDeadline ~= '' and createDeadline ~= '0' then
    return {'IDENTITY_MISMATCH'}
end
-- 完成或聚合状态中的历史owner/token不是新的业务准入证据。
if state ~= 'RUNNING' then
    return {'NOT_RUNNING'}
end
-- owner与token必须仍属于本次真实领取，历史快照或仅持有相同Run身份不能授权读取业务执行材料。
if text(KEYS[1], 'owner', 386) ~= ARGV[4] or text(KEYS[1], 'attemptToken', 16) ~= ARGV[5] then
    return {'STALE_OWNER'}
end
local revision = number(KEYS[1], 'definitionRevision', nil)
local contract = number(KEYS[1], 'contractRevision', nil)
local attempt = number(KEYS[1], 'attempt', nil)
local lease = number(KEYS[1], 'leaseUntil', nil)
local fence = number(KEYS[4], ARGV[2], nil)
number(KEYS[1], 'logicalFireAt', nil)
number(KEYS[1], 'triggeredAt', nil)
local currentRevision = number(KEYS[5], 'definitionRevision', nil)
local deletedRevision = number(KEYS[5], 'deletedRevision', -1)
local definitionJob = text(KEYS[5], 'jobName', 128)
local jobState = text(KEYS[5], 'state', 32)
local schema = text(KEYS[1], 'schemaId', 1024)
local codec = text(KEYS[1], 'wireCodec', 8)
local cancelled = text(KEYS[1], 'cancelRequestedAt', 16)
if cancelled and cancelled ~= '' then
    number(KEYS[1], 'cancelRequestedAt', nil)
end
if failure then
    return {failure}
end
if revision <= 0 or contract <= 0 or attempt <= 0 or lease <= 0 or currentRevision <= 0
        or deletedRevision > currentRevision
        or (jobState ~= 'ENABLED' and jobState ~= 'DISABLED' and jobState ~= 'PAUSED'
        and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
    return {'STORAGE_MISMATCH'}
end
if attempt > 2147483647 then
    return {'LIMIT'}
end
if definitionJob ~= ARGV[2] then
    return {'IDENTITY_MISMATCH'}
end
-- 当前定义可已更新，但旧Run必须继续对应原领取合同，不能把新schema或Worker解释强加给既有attempt。
if string.format('%.0f', revision) ~= ARGV[9] or string.format('%.0f', contract) ~= ARGV[10]
        or string.format('%.0f', attempt) ~= ARGV[6] or currentRevision < revision
        or schema ~= ARGV[11] or not codec or codec == ''
        or (codec ~= 'JSON' and codec ~= 'RAW' and codec ~= 'PROTOBUF')
        or not string.find(',' .. ARGV[12] .. ',', ',' .. codec .. ',', 1, true) then
    return {'CONTRACT_MISMATCH'}
end
-- 已消耗的fence不能回退，读取不能替部分写入重新解释失效token。
if fence < tonumber(ARGV[5]) then
    return {'FENCING_REGRESSION'}
end
-- 串行槽缺席或换主表示排他发布不成立；并行Run也不能借自己的串行占用取得上下文。
local occupied = text(KEYS[3], ARGV[2], 32)
if failure then
    return {failure}
end
if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {'IDENTITY_MISMATCH'}
end
if ARGV[13] == 'PARALLEL' then
    if occupied == ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
elseif ARGV[13] == 'SERIAL_QUEUE' or ARGV[13] == 'DISCARD_IF_RUNNING' then
    if occupied ~= ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
else
    return {'IDENTITY_MISMATCH'}
end
-- 两份租约错位表示权威发布未收敛，不能仅依赖HASH中的较晚截止放行业务。
local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
if not score or score ~= lease then
    return {'STORAGE_MISMATCH'}
end
-- 同次服务端时刻裁决仍存活的租约，不使用业务机器墙钟重建持久执行权。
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
-- 读取不延长租约；服务端已经到期时，旧owner不能因本地尚未感知而进入新的业务执行。
if lease <= now then
    return {'LEASE_EXPIRED'}
end
-- 已有持久取消或删除fence先于载荷交付，不能为待终结的attempt创建新的业务上下文。
if cancelled and cancelled ~= '' or jobState == 'DELETED' or revision <= deletedRevision then
    return {'CANCELLED'}
end
local result = redis.call('HMGET', KEYS[1], unpack(fields))
local parameterlessTrigger
if not result[14] then
    -- 定时投递没有该字段，缺参只适用于已核对的定时 Run；不能把手工请求丢失的正文解释为空参数。
    local trigger = text(KEYS[1], 'triggerType', 16)
    if failure then
        return {failure}
    end
    if trigger == 'CRON' or trigger == 'FIXED_RATE' or trigger == 'FIXED_DELAY' or trigger == 'MISFIRE' then
        result[14] = ''
        parameterlessTrigger = trigger
    end
end
table.insert(result, 1, parameterlessTrigger and 'OK_NO_PARAMETER' or 'OK')
table.insert(result, string.format('%.0f', now))
if parameterlessTrigger then
    table.insert(result, parameterlessTrigger)
end
return result
