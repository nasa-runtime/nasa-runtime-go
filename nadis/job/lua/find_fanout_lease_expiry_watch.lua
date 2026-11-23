-- 业务作用：从同桶已经投递的分片中发现可能解释原生退权看门时刻的当前执行凭证。
-- KEYS：根、watch 索引、原投递游标之前的全部物理分片。ARGV：原根身份、投递游标、扫描到期时刻、租约窗口。
-- 返回：用于再读并原槽复验的物理序号，或无候选；本次发现不改写根、执行权及索引。
local maximum = 9007199254740991

-- field 业务作用：仅取得固定控制字段，任何参数正文或异常大字段都不参与候选发现。
-- 参数说明：
-- - key：原根或同槽分片。
-- - name：规范的固定控制字段。
-- - limit：字段允许的最大文本字节数。
-- 返回：有界字段或 nil。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- positive 业务作用：限制租约时序材料在精确十进制毫秒范围内，禁止从损坏文本猜测到期。
-- 参数说明：
-- - text：原控制字段或冻结参数。
-- 返回：合法正整数，缺席或异常返回 nil。
local function positive(text)
    if type(text) ~= 'string' or #text > 16 or not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if value > maximum or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

if #ARGV ~= 7 or #KEYS < 3 or #KEYS > 1026 then
    return {'NONE'}
end
local root, watch = KEYS[1], KEYS[2]
local cursor, expectedAt, lease = positive(ARGV[5]), positive(ARGV[6]), positive(ARGV[7])
if not cursor or cursor + 2 ~= #KEYS or not expectedAt or not lease
        or redis.call('TYPE', root).ok ~= 'hash' or redis.call('TYPE', watch).ok ~= 'zset' then
    return {'NONE'}
end
local state = field(root, 'state', 16)
local stored = positive(field(root, 'nextWatchAt', 16))
-- 根或到期分数变化时不枚举旧作用域，当前看门入口会重新报告实际状态。
if (state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN') or field(root, 'failurePolicy', 32) ~= 'REASSIGN_ON_FAILURE'
        or field(root, 'fanoutId', #ARGV[1]) ~= ARGV[1] or field(root, 'schedulerQualifier', #ARGV[2]) ~= ARGV[2]
        or field(root, 'rootRunId', #ARGV[3]) ~= ARGV[3] or field(root, 'rootAttempt', 16) ~= ARGV[4]
        or field(root, 'deliveryCursor', 16) ~= ARGV[5] or not stored or stored == expectedAt
        or tonumber(redis.call('ZSCORE', watch, ARGV[1])) ~= expectedAt then
    return {'NONE'}
end
for index = 3, #KEYS do
    local shard, seq = KEYS[index], tostring(index - 3)
    if redis.call('TYPE', shard).ok == 'hash'
            and field(shard, 'state', 32) == 'AWAITING_CAPABILITY'
            and field(shard, 'errorType', 19) == 'LEASE_EXPIRED'
            and field(shard, 'fanoutId', #ARGV[1]) == ARGV[1]
            and field(shard, 'seq', 16) == seq then
        local started = positive(field(shard, 'startedAt', 16))
        local token = field(shard, 'attemptToken', 16)
        -- 已丢失当前 owner 的真实执行凭证才进入原槽复验，孤立摘要不作为调度证据。
        if started and expectedAt - started >= lease and positive(token)
                and field(root, 'fence:' .. seq, 16) == token
                and field(shard, 'owner', 0) == '' and field(shard, 'leaseUntil', 0) == '' then
            return {'FOUND', seq}
        end
    end
end
return {'NONE'}
