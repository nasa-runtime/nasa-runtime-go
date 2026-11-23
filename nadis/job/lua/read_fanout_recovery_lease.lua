-- 业务作用：只读核对原桶内已到期的 Fanout 租约及持权分片，冻结后续撤权所需的身份。
-- KEYS 为原根、分片、leases、receipts、ready。ARGV 为原身份、租约快照、来源、协议和分片上限。
-- 返回：同次 Redis 时刻和有界控制字段，或固定的陈旧与记录拒绝。读取不改动租约、索引或业务入口。

local maximum = 9007199254740991
local root, shard, leases = KEYS[1], KEYS[2], KEYS[3]
if #KEYS ~= 5 or #ARGV ~= 8 then
    return {'RECORD'}
end

-- integer 业务作用：只接受公共精确整数，避免分数或 fencing 因数字表示变化误判为同一租约。
-- 参数说明：
-- - text：需要检查的原持久字段或调用参数。
-- 返回：规范非负整数，缺席、非规范或超限为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text == 0 or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local invalid = false

-- field 业务作用：限制每次控制读取，不加载业务载荷、快照正文或附带诊断。
-- 参数说明：
-- - key：类型已核验的当前根或分片记录。
-- - name：固定控制字段名。
-- - limit：该字段允许的最大字节数。
-- 返回：原字段或 nil；超限后禁止交付任何观察。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        invalid = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

local seq, due, observed, limit = integer(ARGV[2]), integer(ARGV[3]), integer(ARGV[4]), integer(ARGV[8])
if not seq or not due or due == 0 or not observed or observed < due
        or not limit or limit < 1 or limit > 1024 or seq >= limit then
    return {'RECORD'}
end
for i = 1, #KEYS do
    local kind = redis.call('TYPE', KEYS[i]).ok
    local expected = i <= 2 and 'hash' or 'zset'
    if kind == 'none' and i <= 3 then
        return {'STALE'}
    end
    if kind ~= expected and kind ~= 'none' then
        return {'RECORD'}
    end
end
local member = ARGV[1] .. ':' .. ARGV[2]
local scoreText = redis.call('ZSCORE', leases, member)
if not scoreText or tonumber(scoreText) ~= due then
    -- 同槽索引已推进或退场时，原扫描不能解释为新一轮租约的撤权依据。
    return {'STALE'}
end

local rootState = field(root, 'state', 16)
local shardState = field(shard, 'state', 16)
if invalid or not rootState or not shardState then
    return {'RECORD'}
end
if (rootState ~= 'COMMITTED' and rootState ~= 'WAITING_CHILDREN' and rootState ~= 'CANCELLING') or shardState ~= 'RUNNING' then
    -- 只有仍承载活跃或取消责任的根与运行中的分片可以交付旧执行权定位。
    return {'STALE'}
end

local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < observed or now > maximum then
    return {'CLOCK_MISMATCH'}
end
local names = {'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'failurePolicy', 'shardTotal'}
local sizes = {32, 16, 128, 16, 32, 128, 16, 1024, 8, 20, 16}
local facts = {'OK', string.format('%.0f', now), rootState}
for i, name in ipairs(names) do
    local value = field(root, name, sizes[i])
    if not value or value == '' then
        return {'RECORD'}
    end
    facts[3 + i] = value
end
local total = integer(facts[14])
if not total or total <= seq or total > limit or field(root, 'fanoutId', 32) ~= ARGV[1]
        or field(shard, 'fanoutId', 32) ~= ARGV[1] or field(root, 'schedulerQualifier', #ARGV[5]) ~= ARGV[5]
        or field(shard, 'schedulerQualifier', #ARGV[5]) ~= ARGV[5]
        or field(shard, 'protocolVersion', 16) ~= ARGV[7] or field(shard, 'seq', 16) ~= ARGV[2]
        or field(shard, 'shardIndex', 16) ~= ARGV[2] or field(shard, 'executionKey', #ARGV[6]) ~= ARGV[6] then
    return {'RECORD'}
end
for _, i in ipairs({1, 5, 6, 7, 8, 9, 11}) do
    if field(shard, names[i], sizes[i]) ~= facts[3 + i] then
        return {'RECORD'}
    end
end

local lease = integer(field(shard, 'leaseUntil', 16))
local epoch = field(shard, 'assignmentEpoch', 16)
local attempt = field(shard, 'attempt', 16)
local startedAt = field(shard, 'startedAt', 16)
local token = field(shard, 'attemptToken', 16)
local owner = field(shard, 'owner', 386)
local fence = field(root, 'fence:' .. ARGV[2], 16)
local started = integer(startedAt)
-- 双份租约、当前执行令牌及进入运行后的索引退场必须同时成立，防止错位记录被当成已失权。
if invalid or lease ~= due or not integer(epoch) or (integer(attempt) or 0) <= 0 or not started
        or started <= 0 or started >= due or (integer(token) or 0) <= 0 or token ~= fence or not owner or owner == ''
        or redis.call('ZSCORE', KEYS[4], member) or redis.call('ZSCORE', KEYS[5], member) then
    return {'RECORD'}
end
facts[15], facts[16], facts[17], facts[18], facts[19] = epoch, attempt, startedAt, token, owner
return facts
