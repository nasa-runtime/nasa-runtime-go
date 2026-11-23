-- 业务作用：冻结已对账且到期的 Fanout 清理批次，只读取原游标内可以重新核对的分片与接收定位。
-- KEYS为根、GC、roots/watch及原序分片。ARGV为根身份、游标、时间及分片稳定执行标识。
-- 返回日期和固定行数组，或确定拒绝。未对账和未到期时绝不交付清理材料。

local maximum = 9007199254740991
local root = KEYS[1]

-- integer 业务作用：只承认共同精确整数，禁止歧义游标、代次和时间进入清理批次。
-- 参数说明：
-- - text：原字段或参数文本。
-- 返回：规范非负整数，非法时为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local number = tonumber(text)
    if not number or number > maximum then
        return nil
    end
    return number
end

local overLimit = false

-- field 业务作用：只读取明确的有界控制字段，不装载参数、摘要或独立操作的大字段。
-- 参数说明：
-- - key：已复验类型的原键。
-- - name：固定控制字段名。
-- - limit：该字段最大允许字节。
-- 返回：有界值或 nil。超量使整批观察拒绝。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        overLimit = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

local total, cursor, count = integer(ARGV[8]), integer(ARGV[9]), integer(ARGV[12])
if not total or total < 1 or total > 1024 or not cursor or cursor > total
        or not count or count > total - cursor or count == 0 and cursor < total
        or #KEYS ~= 3 + count or #ARGV ~= 12 + count then
    return {'LIMIT'}
end
local kind = redis.call('TYPE', root).ok
if kind ~= 'hash' then
    return {kind == 'none' and 'STALE' or 'STORAGE_MISMATCH'}
end
local names = {'fanoutId', 'schedulerQualifier', 'rootRunId', 'rootAttempt', 'rootJobName',
    'rootScheduleShard'}
for i, name in ipairs(names) do
    if field(root, name, #ARGV[i]) ~= ARGV[i] then
        return {overLimit and 'LIMIT' or 'STALE'}
    end
end
local status = field(root, 'state', 16)
local cleanupPending = field(root, 'fanoutCleanupIntent', 64)
local cleanupCompleted = field(root, 'fanoutCleanupCompleted', 64)
if overLimit or cleanupPending and (#cleanupPending ~= 64 or string.find(cleanupPending, '[^0-9a-f]'))
        or cleanupCompleted and (#cleanupCompleted ~= 64 or string.find(cleanupCompleted, '[^0-9a-f]')) then
    return {'STORAGE_MISMATCH'}
end
if cleanupPending ~= cleanupCompleted then
    -- 已有未确认的删除意图时，余下分片和索引不能作为下一批已经取得授权的证据。
    return {'CLEANUP_UNSETTLED'}
end
if status ~= ARGV[7] or field(root, 'shardTotal', #ARGV[8]) ~= ARGV[8] then
    return {overLimit and 'LIMIT' or 'STALE'}
end
local terminal = {SUCCEEDED = true, FAILED = true, DEAD = true, SKIPPED = true, CANCELLED = true}
if status == 'CLEANING' then
    return {'COORDINATION'}
end
if ARGV[7] ~= 'SUCCEEDED' and ARGV[7] ~= 'PARTIAL_FAILED' and ARGV[7] ~= 'FAILED' and ARGV[7] ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end
if redis.call('HEXISTS', root, 'cancelIntentDigest') == 1 then
    -- 独立取消和创建账只能沿原对账及清理合同结束，不能将普通回收用作旁路。
    return {'COORDINATION'}
end
if status == 'FAILED' and field(root, 'errorType', 128) == 'FANOUT_CREATE_TIMEOUT'
        and integer(field(root, 'committedAt', 16) or '0') == 0 then
    -- 原创建超时根的分片可能尚未全部写入，只有创建流程掌握其部分写范围。
    return {'COORDINATION'}
end
if status == 'CANCELLED' and integer(field(root, 'committedAt', 16) or '0') == 0 then
    -- 未提交范围的缺位与旧终态占位不同于已发布分片，沿原创建协调入口回收。
    return {'COORDINATION'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local expiry = integer(field(root, 'expireAt', 16))
local reconciled = integer(field(root, 'reconciledAt', 16) or '0')
local current = integer(field(root, 'cleanupCursor', 16) or '0')
local finished = integer(field(root, 'finishedAt', 16))
if overLimit or now <= 0 or now > maximum or not expiry or not reconciled or reconciled > now
        or not current or current > total or not finished or finished <= 0 or expiry <= finished then
    return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
end
-- 旧游标和期限只能报告陈旧，批次观察不能跳过对方已持久推进的分片。
if current ~= cursor or expiry ~= integer(ARGV[10]) then
    return {'STALE'}
end
if expiry > now then
    return {'NOT_DUE'}
end
if reconciled == 0 then
    return {'NOT_RECONCILED'}
end
if reconciled ~= integer(ARGV[11]) then
    return {'STALE'}
end
local pending = field(root, 'fanoutOrdinaryReconcileIntent', 64)
local completed = field(root, 'fanoutOrdinaryReconcileCompleted', 64)
if overLimit or pending ~= completed or pending and (#pending ~= 64 or string.find(pending, '[^0-9a-f]'))
        or reconciled < finished or redis.call('TYPE', KEYS[2]).ok ~= 'zset' or redis.call('TYPE', KEYS[3]).ok ~= 'zset'
        or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= expiry or tonumber(redis.call('ZSCORE', KEYS[3], ARGV[1])) ~= expiry then
    return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
end

local rows = {}
for i = 1, count do
    local seq = tostring(cursor + i - 1)
    local key, execution = KEYS[3 + i], ARGV[12 + i]
    if redis.call('TYPE', key).ok ~= 'hash' or redis.call('HEXISTS', key, 'fanoutLeaseRecoveryIntent') == 1 then
        -- 撤权未完成的分片仍承载原执行证据，回收不能销毁其未决责任。
        return {'STORAGE_MISMATCH'}
    end
    local state = field(key, 'state', 16)
    local epoch = integer(field(key, 'assignmentEpoch', 16))
    local completedAt = integer(field(key, 'finishedAt', 16))
    local owner = field(key, 'owner', 0) or ''
    local lease = field(key, 'leaseUntil', 16) or ''
    local target = field(key, 'targetNodeIdentity', 257) or ''
    local message = field(key, 'inboxMessageId', 41) or ''
    -- 仍在执行或无法识别的原位分片不能生成删除坐标，缺席行也不得悄悄跳过。
    if field(key, 'fanoutId', 32) ~= ARGV[1] or field(key, 'schedulerQualifier', #ARGV[2]) ~= ARGV[2]
            or field(key, 'seq', 16) ~= seq or field(key, 'shardIndex', 16) ~= seq
            or field(key, 'rootRunId', 32) ~= ARGV[3] or field(key, 'executionKey', #execution) ~= execution
            or field(key, 'shardTotal', 16) ~= ARGV[8] or overLimit or not terminal[state or ''] or not epoch
            or not completedAt or completedAt <= 0 or completedAt > finished or owner ~= '' or lease ~= '' and lease ~= '0'
            or target == '' and message ~= '' then
        return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
    end
    rows[i] = {seq, string.format('%.0f', epoch), target, message, state, string.format('%.0f', completedAt)}
end
return {'OK', string.format('%.0f', now), rows}
