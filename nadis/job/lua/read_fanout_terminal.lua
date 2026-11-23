-- 业务作用：原子核对 Fanout 根终态、全部物理分片及三个执行索引的退出，并读取原回收截止。
-- KEYS 为原根、GC、receipt、Ready、lease 及原序分片；ARGV 为十项冻结根定位和每个分片的稳定执行身份。
-- 返回：Redis 时刻、完成/保留/对账时间、原异常归因与五类完整计数，或单项拒绝。脚本只读。

local maximum = 9007199254740991
local root = KEYS[1]

-- integer 业务作用：只采用共同精确范围内的规范非负整数，避免歧义分数和计数进入终态证据。
-- 参数说明：
-- - text：固定控制字段或原参数文本。
-- 返回：合法整数，否则为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local overLimit = false

-- field 业务作用：在读取前限制控制字段字节，确保业务载荷和损坏大字段不进入汇总证据。
-- 参数说明：
-- - key：当前已确定类型的根或原序分片 HASH。
-- - name：读取合同中的固定控制字段。
-- - limit：字段预算。
-- 返回：有界文本或 nil，超限记录整批失败。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        overLimit = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

local total = integer(ARGV[8])
if not total or total < 1 or total > 1024 or #KEYS ~= total + 5 or #ARGV ~= total + 10 then
    return {'LIMIT'}
end
local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {'STALE'}
end
if kind ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
local rootNames = {'fanoutId', 'schedulerQualifier', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
    'state', 'shardTotal', 'expireAt', 'cancelReason'}
for index, name in ipairs(rootNames) do
    local expected = ARGV[index]
    local actual = field(root, name, #expected)
    if index == 10 and not actual then
        actual = ''
    end
    if overLimit or actual ~= expected then
        return {overLimit and 'LIMIT' or 'STALE'}
    end
end
-- 创建中断或独立取消的终态有自身对账凭据，不能绕过原控制流程开启普通汇总。
if redis.call('HEXISTS', root, 'cancelIntentDigest') == 1 then
    return {'COORDINATION'}
end
for i = 2, 5 do
    local indexKind = redis.call('TYPE', KEYS[i]).ok
    if indexKind ~= 'zset' and (i == 2 or indexKind ~= 'none') then
        return {'STORAGE_MISMATCH'}
    end
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local finished = integer(field(root, 'finishedAt', 16))
local expiry = integer(ARGV[9])
local reconciled = integer(field(root, 'reconciledAt', 16) or '0')
local committed = integer(field(root, 'committedAt', 16) or '0')
local errorType = field(root, 'errorType', 128) or ''
if overLimit or now > maximum or not finished or finished <= 0 or finished > now or not expiry
        or expiry <= finished or not reconciled or reconciled ~= 0 and (reconciled < finished or reconciled > now)
        or string.find(errorType, '[^A-Z0-9_]') or tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1])) ~= expiry then
    return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
end
-- 原运行时可能直接发布创建超时的根终态，此时原创建流程仍负责未建成的分片。
if ARGV[7] == 'FAILED' and committed == 0 and errorType == 'FANOUT_CREATE_TIMEOUT' then
    return {'COORDINATION'}
end
if ARGV[7] == 'CANCELLED' and committed == 0 then
    -- 提交前取消可以留下真实缺位和旧占位，须用原创建范围复核。
    return {'UNCOMMITTED_CANCEL'}
end
if not committed or committed <= 0 or finished < committed then
    return {'STORAGE_MISMATCH'}
end
if integer(field(root, 'createdShardCount', 16)) ~= total then
    return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
end

local categories = {SUCCEEDED = 1, FAILED = 2, DEAD = 3, SKIPPED = 4, CANCELLED = 5}
local counts = {0, 0, 0, 0, 0}
for seq = 0, total - 1 do
    local shard = KEYS[6 + seq]
    if redis.call('TYPE', shard).ok ~= 'hash' or redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 1 then
        -- 正在发布的租约撤权还可能缺少聚合结果或事件，不能据此回填普通根。
        return {'STORAGE_MISMATCH'}
    end
    local seqText = tostring(seq)
    local executionKey = ARGV[11 + seq]
    local category = categories[field(shard, 'state', 16) or '']
    local completed = integer(field(shard, 'finishedAt', 16))
    local owner = field(shard, 'owner', 0) or ''
    local lease = field(shard, 'leaseUntil', 16) or ''
    local outcome = field(shard, 'resultCode', 128)
    -- 计数不能代替当前物理记录，来源、位置、完成时刻或执行权残留有冲突时整批拒绝。
    if field(shard, 'fanoutId', 32) ~= ARGV[1] or field(shard, 'schedulerQualifier', #ARGV[2]) ~= ARGV[2]
            or field(shard, 'rootRunId', 32) ~= ARGV[3] or field(shard, 'seq', 16) ~= seqText
            or field(shard, 'shardIndex', 16) ~= seqText or field(shard, 'shardTotal', 16) ~= ARGV[8]
            or field(shard, 'executionKey', #executionKey) ~= executionKey or overLimit or not category
            or not completed or completed <= 0 or completed > finished or owner ~= ''
            or lease ~= '' and lease ~= '0' or not outcome or outcome == '' then
        return {overLimit and 'LIMIT' or 'STORAGE_MISMATCH'}
    end
    local member = ARGV[1] .. ':' .. seqText
    for index = 3, 5 do
        if redis.call('ZSCORE', KEYS[index], member) then
            return {'INDEX_MISMATCH'}
        end
    end
    counts[category] = counts[category] + 1
end
local counterNames = {'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}
for index, count in ipairs(counts) do
    if integer(field(root, counterNames[index], 16)) ~= count then
        return {overLimit and 'LIMIT' or 'COUNT_MISMATCH'}
    end
end
local state = counts[2] + counts[3] > 0 and 'FAILED'
    or (counts[4] > 0 and 'PARTIAL_FAILED' or (counts[5] == total and 'CANCELLED' or 'SUCCEEDED'))
if ARGV[7] ~= state and not (ARGV[7] == 'CANCELLED' and ARGV[10] ~= '') then
    return {'COUNT_MISMATCH'}
end
return {'OK', string.format('%.0f', now), string.format('%.0f', finished), ARGV[9], string.format('%.0f', reconciled),
    errorType, tostring(counts[1]), tostring(counts[2]), tostring(counts[3]), tostring(counts[4]), tostring(counts[5])}
