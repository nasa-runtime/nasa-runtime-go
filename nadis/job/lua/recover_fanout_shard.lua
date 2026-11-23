-- 业务作用：失效的执行租约在原桶撤权，并按原策略安排重试、能力等候或终态结算。
-- KEYS 为租约观察五键、roots/watch、completion、GC，终态分支附带原序分片。
-- ARGV 为租约观察原参数、原控制事实、Worker 重试策略、保留期、完成流上限及恢复意图。
-- 返回：完整下一状态、Redis 时刻、可见时刻和可选桶终态，或固定无写拒绝。

local maximum = 9007199254740991
local root, shard, leases, receipts, ready = KEYS[1], KEYS[2], KEYS[3], KEYS[4], KEYS[5]
local watch, completion, gc = KEYS[6], KEYS[7], KEYS[8]
if #KEYS < 8 or #KEYS > 1032 or #ARGV ~= 30 then
    return {'LIMIT'}
end
local pending = 'fanoutLeaseRecoveryIntent'
if redis.call('TYPE', shard).ok == 'hash' and redis.call('HEXISTS', shard, pending) == 1 then
    -- 原命令可能已经撤权或结算部分事实，另一恢复不能接管未决迁移。
    return {'UNSETTLED'}
end

-- observe 业务作用：复用同槽到期观察，保证首写前仍是相同根与原执行尝试。
-- 参数说明：
-- - KEYS：原根、分片和三份执行索引。
-- - ARGV：原到期观察的身份、时钟和约束。
-- 返回：完整控制事实或确定的拒绝，不执行写入。
local function observe(KEYS, ARGV)
    -- LEASE_OBSERVATION
end

local proof = observe({unpack(KEYS, 1, 5)}, {unpack(ARGV, 1, 8)})
if proof[1] ~= 'OK' then
    return proof
end
for i = 3, #proof do
    if proof[i] ~= ARGV[6 + i] then
        -- 包括 owner 与 token 的整个当前事实必须仍等于原观察，避免撤回同分值下的后继执行权。
        return {'STALE'}
    end
end

local nowText, rootState = proof[2], proof[3]
local now, maxAttempts, delay = tonumber(nowText), tonumber(ARGV[26]), tonumber(ARGV[27])
local retention, streamLimit, intent = tonumber(ARGV[28]), tonumber(ARGV[29]), ARGV[30]
local policy, total, attempt = proof[13], tonumber(proof[14]), tonumber(proof[16])
if not maxAttempts or maxAttempts < 0 or maxAttempts > 2147483647 or maxAttempts % 1 ~= 0
        or not delay or delay < 0 or delay > maximum or delay % 1 ~= 0 or not retention or retention <= 0
        or not streamLimit or streamLimit <= 0 or #intent ~= 64 or string.find(intent, '[^0-9a-f]')
        or rootState ~= 'CANCELLING' and (maxAttempts == 0 or delay == 0) then
    return {'RECORD'}
end
local nextState = 'DEAD'
if rootState == 'CANCELLING' then
    nextState = 'CANCELLED'
elseif attempt < maxAttempts then
    nextState = policy == 'REASSIGN_ON_FAILURE' and 'AWAITING_CAPABILITY' or 'RECEIVED'
end
local terminal = nextState == 'DEAD' or nextState == 'CANCELLED'
if #KEYS ~= 8 + (terminal and total or 0) then
    return {'LIMIT'}
end
for _, item in ipairs({{watch, 'zset'}, {completion, 'stream'}, {gc, 'zset'}}) do
    local kind = redis.call('TYPE', item[1]).ok
    if kind ~= item[2] and kind ~= 'none' then
        return {'RECORD'}
    end
end
local member = ARGV[1] .. ':' .. ARGV[2]
local currentWatch = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if not currentWatch or currentWatch <= 0 or currentWatch > maximum or currentWatch % 1 ~= 0
        or redis.call('ZSCORE', gc, ARGV[1]) then
    return {'RECORD'}
end

local categories = {SUCCEEDED = 1, FAILED = 2, DEAD = 3, SKIPPED = 4, CANCELLED = 5}
local counters = {'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}
local count, counts = 0, {0, 0, 0, 0, 0}
if terminal then
    local execution = string.sub(ARGV[6], 1, #ARGV[6] - #ARGV[2])
    for i = 1, total do
        local key, seq = KEYS[8 + i], tostring(i - 1)
        -- 末片统计先核对全部物理身份和终态索引，避免借错位或半写分片开放桶回填。
        if redis.call('TYPE', key).ok ~= 'hash' or redis.call('HSTRLEN', key, 'state') > 20
                or redis.call('HSTRLEN', key, 'executionKey') ~= #execution + #seq
                or redis.call('HSTRLEN', key, 'fanoutId') ~= #ARGV[1] or redis.call('HSTRLEN', key, 'seq') ~= #seq
                or redis.call('HSTRLEN', key, 'shardIndex') ~= #seq or redis.call('HSTRLEN', key, 'shardTotal') ~= #proof[14]
                or redis.call('HSTRLEN', key, 'rootRunId') ~= #proof[4] or redis.call('HSTRLEN', key, 'schedulerQualifier') ~= #ARGV[5]
                or redis.call('HGET', key, 'fanoutId') ~= ARGV[1] or redis.call('HGET', key, 'seq') ~= seq
                or redis.call('HGET', key, 'shardIndex') ~= seq or redis.call('HGET', key, 'shardTotal') ~= proof[14]
                or redis.call('HGET', key, 'rootRunId') ~= proof[4] or redis.call('HGET', key, 'schedulerQualifier') ~= ARGV[5]
                or redis.call('HGET', key, 'executionKey') ~= execution .. seq or redis.call('HEXISTS', key, pending) == 1 then
            return {'RECORD'}
        end
        local state = redis.call('HGET', key, 'state')
        local index = categories[state]
        if index then
            local sibling = ARGV[1] .. ':' .. seq
            if redis.call('HSTRLEN', key, 'finishedAt') > 16 or redis.call('HSTRLEN', key, 'leaseUntil') > 1
                    or redis.call('HSTRLEN', key, 'owner') ~= 0 or redis.call('HSTRLEN', key, 'resultCode') == 0
                    or redis.call('HSTRLEN', key, 'resultCode') > 128 then
                return {'RECORD'}
            end
            local finished = redis.call('HGET', key, 'finishedAt')
            local oldLease = redis.call('HGET', key, 'leaseUntil') or ''
            if not finished or not string.match(finished, '^[1-9][0-9]*$') or tonumber(finished) > now
                    or oldLease ~= '' and oldLease ~= '0' or redis.call('ZSCORE', leases, sibling)
                    or redis.call('ZSCORE', ready, sibling) or redis.call('ZSCORE', receipts, sibling) then
                return {'RECORD'}
            end
            counts[index] = counts[index] + 1
            count = count + 1
        elseif state ~= 'RUNNING' and state ~= 'RECEIVED' and state ~= 'AWAITING_CAPABILITY' and state ~= 'AWAITING_RECEIPT' then
            return {'RECORD'}
        end
    end
    for i, name in ipairs(counters) do
        local text = tostring(counts[i])
        if redis.call('HSTRLEN', root, name) ~= #text or redis.call('HGET', root, name) ~= text then
            return {'COUNT_MISMATCH'}
        end
    end
end

-- 受保护取消根须由原取消账完成并记录对应事件，撤权只负责使其最后一个分片达到终态。
local managedCancel = rootState == 'CANCELLING' and redis.call('HEXISTS', root, 'cancelIntentDigest') == 1
local completesRoot = terminal and count + 1 == total and not managedCancel
if completesRoot then
    for _, name in ipairs({'finishedAt', 'expireAt', 'reconciledAt'}) do
        local size = redis.call('HSTRLEN', root, name)
        if size > 1 or size == 1 and redis.call('HGET', root, name) ~= '0' then
            return {'RECORD'}
        end
    end
end
local horizon = nextState == 'RECEIVED' and delay or (completesRoot and retention or 0)
if horizon > maximum - now then
    return {'CLOCK_MISMATCH'}
end
for _, key in ipairs(KEYS) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl ~= -2 and ttl <= horizon then
        return {'RETENTION_LIMIT'}
    end
end

local visible, finalState, expiry = '0', '', '0'
-- 原生续租仍核对旧 owner 和 token，须在同一次首写撤销 owner 并使双份截止失配，阻止其它恢复采用半成状态。
redis.call('HSET', shard, pending, intent, 'owner', '', 'leaseUntil', '1')
redis.call('ZREM', leases, member)
if nextState == 'RECEIVED' then
    visible = string.format('%.0f', now + delay)
    -- 先建立后继唤醒坐标再开放新尝试；撤权未产生业务摘要，空字段适用原 Worker 的结果预算。
    redis.call('ZADD', ready, visible, member)
    redis.call('HSET', shard, 'state', nextState, 'owner', '', 'leaseUntil', '',
        'resultCode', 'RETRY', 'resultSummary', '', 'startVisibleAt', visible)
elseif nextState == 'AWAITING_CAPABILITY' then
    -- 重分配候选由根看门点接管，只发布等候及成对坐标，不在撤权时选择新节点。
    redis.call('HSET', root, 'nextWatchAt', nowText)
    redis.call('ZADD', watch, nowText, ARGV[1])
    redis.call('HSET', shard, 'state', nextState, 'owner', '', 'leaseUntil', '', 'errorType', 'LEASE_EXPIRED')
else
    local result = nextState == 'DEAD' and 'LEASE_EXPIRED' or 'CANCELLED'
    local reason = nextState == 'DEAD' and 'LEASE_EXPIRED' or 'ROOT_CANCELLING'
    redis.call('HSET', shard, 'state', nextState, 'owner', '', 'leaseUntil', '', 'finishedAt', nowText,
        'resultCode', result, 'errorType', reason, 'resultSummary', '')
    redis.call('HINCRBY', root, counters[categories[nextState]], 1)
    if completesRoot then
        finalState = rootState == 'CANCELLING' and 'CANCELLED' or 'FAILED'
        expiry = string.format('%.0f', now + retention)
        -- 保留期索引先到位，但只有分片终态和计数全部落盘后才发布桶终态并通知普通槽。
        redis.call('ZADD', gc, expiry, ARGV[1])
        redis.call('HSET', root, 'state', finalState, 'finishedAt', nowText, 'expireAt', expiry)
        redis.call('XADD', completion, 'MAXLEN', '~', ARGV[29], '*', 'event', 'FANOUT_COMPLETED',
            'fanoutId', ARGV[1], 'rootRunId', proof[4], 'state', finalState)
    end
end
-- 只有本次持久迁移全量完成才移除意图，保留半写证据阻止重新撤权。
redis.call('HDEL', shard, pending)
return {'OK', nextState, nowText, visible, finalState, expiry}
