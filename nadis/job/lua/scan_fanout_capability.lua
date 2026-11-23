-- 业务作用：读取同一环形窗口内等待能力及未建立收件的分片，或以旧游标推进轮询位置。
-- KEYS 为原根，观察时附带按原序派生的分片。ARGV 为源身份、游标、上限、时刻及稳定执行标识。
-- 返回：当前候选及同次 Redis 时刻，或已确认的游标变更；拒绝只读返回。

local maximum = 9007199254740991
local root = KEYS[1]

-- integer 业务作用：确保游标、时刻与分片范围在多运行时的共同精确整数域内。
-- 参数说明：
-- - text：需要验证的原控制字段或参数。
-- 返回：规范非负整数，非法或超限时为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text == 0 or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local number = tonumber(text)
    if not number or number > maximum then
        return nil
    end
    return number
end

local oversized = false

-- field 业务作用：仅读取有界的根和分片控制字段，保护候选选择的内存边界。
-- 参数说明：
-- - key：类型已核验的原持久键。
-- - name：固定控制字段名。
-- - limit：字段最大字节数。
-- 返回：字段文本或 nil；超限时后续拒绝整个观察。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

local total, cursor, count, observed = integer(ARGV[8]), integer(ARGV[9]), integer(ARGV[10]), integer(ARGV[11])
if not total or total < 1 or total > 1024 or not cursor or cursor > total or not count or count < 1 or count > total or not observed
        or #KEYS ~= 1 + (observed == 0 and count or 0) or #ARGV ~= 16 + (observed == 0 and count or 0) then
    return {'LIMIT'}
end
local kind = redis.call('TYPE', root).ok
if kind ~= 'hash' then
    return {kind == 'none' and 'STALE' or 'RECORD'}
end
local rootNames = {'fanoutId', 'schedulerQualifier', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'state', 'shardTotal'}
for i, name in ipairs(rootNames) do
    local limit = name == 'state' and 20 or #ARGV[i]
    if field(root, name, limit) ~= ARGV[i] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
if ARGV[7] ~= 'COMMITTED' and ARGV[7] ~= 'WAITING_CHILDREN' then
    return {'STALE'}
end
if field(root, 'workerName', #ARGV[12]) ~= ARGV[12] or field(root, 'contractRevision', #ARGV[13]) ~= ARGV[13]
        or field(root, 'schemaId', #ARGV[14]) ~= ARGV[14] or field(root, 'wireCodec', #ARGV[15]) ~= ARGV[15]
        or redis.call('HEXISTS', root, 'cancelIntentDigest') == 1 then
    return {'RECORD'}
end
local current = integer(field(root, 'capabilityCursor', 16) or '0')
if oversized or not current or current > total then
    return {'RECORD'}
end
-- 同槽 CAS 只认可本次扫描的旧坐标，避免另一个扫描者重复推进或跳过等待成员。
if current ~= cursor then
    return {'STALE'}
end
local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or now < observed then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
local nextCursor = (cursor + count) % total
if observed > 0 then
    -- 候选可能已完成各自的独立操作。游标推进只依赖原根和旧位置，不把已有改派当作回滚条件。
    if current ~= nextCursor then
        redis.call('HSET', root, 'capabilityCursor', tostring(nextCursor))
    end
    return {'ADVANCED', nowText, tostring(cursor), tostring(nextCursor)}
end
local deliveryText = field(root, 'deliveryCursor', 16)
local delivered = integer(deliveryText)
if oversized or not delivered or delivered > total then
    return {'RECORD'}
end
-- 已投递范围变化时重新采样，避免把独立首投阶段当作改派后未发消息。
if deliveryText ~= ARGV[16] then
    return {'STALE'}
end

local states = {
    AWAITING_CAPABILITY = true,
    AWAITING_RECEIPT = true,
    RECEIVED = true,
    RUNNING = true,
    SUCCEEDED = true,
    FAILED = true,
    DEAD = true,
    SKIPPED = true,
    CANCELLED = true,
}
local rows = {}
for i = 1, count do
    local key = KEYS[i + 1]
    local seq = tostring((cursor + i - 1) % total)
    if redis.call('TYPE', key).ok ~= 'hash' then
        return {'RECORD'}
    end
    local state = field(key, 'state', 20)
    local execution = ARGV[16 + i]
    if not states[state or ''] or field(key, 'seq', 16) ~= seq or field(key, 'shardIndex', 16) ~= seq
            or field(key, 'fanoutId', 32) ~= ARGV[1] or field(key, 'schedulerQualifier', #ARGV[2]) ~= ARGV[2]
            or field(key, 'rootRunId', 32) ~= ARGV[3] or field(key, 'executionKey', #execution) ~= execution
            or field(key, 'shardTotal', 16) ~= ARGV[8] or oversized then
        return {'RECORD'}
    end
    local epoch, message, epochNumber, pending
    if state == 'AWAITING_CAPABILITY' or (state == 'AWAITING_RECEIPT' and tonumber(seq) < delivered) then
        epoch = field(key, 'assignmentEpoch', 16)
        message = field(key, 'inboxMessageId', 41) or ''
        epochNumber = integer(epoch)
        pending = state == 'AWAITING_RECEIPT' and epochNumber and epochNumber > 0 and message == ''
    end
    if oversized then
        return {'RECORD'}
    end
    if state == 'AWAITING_CAPABILITY' or pending then
        local owner = field(key, 'owner', 0) or ''
        local lease = field(key, 'leaseUntil', 16) or ''
        local target = field(key, 'targetNodeIdentity', 257)
        local startup = field(key, 'targetStartupId', 128)
        local assignments = field(key, 'assignmentCount', 16)
        local assignmentCount = integer(assignments)
        local heartbeat = field(key, 'targetHeartbeatRevision', 16)
        -- 仍持权、之前未决或工作合同不一致的记录不能提供候选；轮询不改上一次的执行定位。
        if owner ~= '' or lease ~= '' and lease ~= '0' or not target or target == '' or not startup or startup == ''
                or not epochNumber or not assignmentCount or assignmentCount < 1 or assignmentCount > 2147483647
                or (integer(heartbeat) or 0) <= 0
                or field(key, 'workerName', #ARGV[12]) ~= ARGV[12] or field(key, 'contractRevision', #ARGV[13]) ~= ARGV[13]
                or field(key, 'schemaId', #ARGV[14]) ~= ARGV[14] or field(key, 'wireCodec', #ARGV[15]) ~= ARGV[15] or oversized
                or redis.call('HEXISTS', key, 'fanoutLeaseRecoveryIntent') == 1
                or (pending and field(key, 'receiptDeadlineAt', 0) ~= '') or oversized then
            return {'RECORD'}
        end
        rows[#rows + 1] = {seq, target, startup, epoch, assignments, heartbeat, message, pending and 'DELIVERY' or 'CAPABILITY'}
    end
end
return {'OK', nowText, rows}
