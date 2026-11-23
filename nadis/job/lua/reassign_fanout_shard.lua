-- 业务作用：在同桶复验能力等待分片，先解除旧代次的收件责任，再发布稳定物理分片的新代次。
-- KEYS 依次为 root、shard、receipts、ready、leases、旧 inbox。ARGV 前十一项沿用失败改派合同，
-- 随后为原目标证据、新代次计数、根和物理标识、目标活跃窗口及原桶观察。
-- 返回：已确认的新代次、计数和时刻，或固定的零写拒绝。
local maximum = 9007199254740991
local root, shard, receipts, ready, leases, inbox = unpack(KEYS)
if #KEYS ~= 6 or #ARGV ~= 35 or ARGV[8] ~= 'redis-job-fanout' or ARGV[10] ~= 'FAILURE' then
    return {'RECORD'}
end

-- integer 业务作用：只采用共同精确整数比较旧权威、下一代次和两槽时间窗口。
-- 参数说明：
-- - text：原持久文本或冻结命令参数。
-- 返回：规范非负整数；缺席、非规范或超限返回 nil。
local function integer(text)
    if type(text) ~= 'string' or #text < 1 or #text > 16 or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local oversized = false

-- field 业务作用：在固定预算下核对业务身份及控制事实，避免读取载荷或过长的损坏控制字段。
-- 参数说明：
-- - key：已核对类型的根或分片 HASH。
-- - name：本操作允许读取的固定字段。
-- - limit：对应字段的最大字节数。
-- 返回：原字段；缺席或超限时为 nil，超限使后续零写退出。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

local seq, total = integer(ARGV[2]), integer(ARGV[27])
local previousEpoch, previousCount = integer(ARGV[4]), integer(ARGV[14])
local nextEpoch, nextCount, limit = integer(ARGV[16]), integer(ARGV[17]), integer(ARGV[9])
local oldHeartbeat, targetHeartbeat = integer(ARGV[13]), integer(ARGV[7])
local changedNode = ARGV[5] ~= ARGV[3]
if not seq or not total or seq >= total or total > 1024 or not previousEpoch or previousEpoch >= maximum
        or nextEpoch ~= previousEpoch + 1 or not limit or limit < 1 or limit > 2147483647
        or not previousCount or previousCount < 1 or previousCount > 2147483647 or previousCount - 1 > previousEpoch
        or not oldHeartbeat or oldHeartbeat == 0 or not targetHeartbeat or targetHeartbeat == 0
        or (changedNode and (previousCount >= limit or nextCount ~= previousCount + 1))
        or (not changedNode and (nextCount ~= previousCount or (ARGV[6] == ARGV[12] and targetHeartbeat <= oldHeartbeat))) then
    return {'RECORD'}
end
for index, expected in ipairs({'hash', 'hash', 'zset', 'zset', 'zset', 'stream'}) do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if kind == 'none' and index <= 2 then
        return {'STALE'}
    end
    if kind ~= 'none' and kind ~= expected then
        return {'RECORD'}
    end
end
local rootState = field(root, 'state', 20)
local shardState = field(shard, 'state', 20)
-- 已关闭的根、运行中的分片或已经推进的代次不能被旧候选重新打开。
if (rootState ~= 'COMMITTED' and rootState ~= 'WAITING_CHILDREN') or shardState ~= 'AWAITING_CAPABILITY'
        or field(shard, 'assignmentEpoch', 16) ~= ARGV[4]
        or field(shard, 'targetNodeIdentity', 257) ~= ARGV[3]
        or field(shard, 'targetStartupId', 128) ~= ARGV[12]
        or field(shard, 'targetHeartbeatRevision', 16) ~= ARGV[13]
        or field(shard, 'assignmentCount', 16) ~= ARGV[14]
        or (field(shard, 'inboxMessageId', 41) or '') ~= ARGV[15]
        or redis.call('HEXISTS', root, 'cancelIntentDigest') == 1 then
    return {oversized and 'RECORD' or 'STALE'}
end
local rootFields = {
    {'rootAttempt', 20}, {'rootJobName', 21}, {'rootScheduleShard', 22},
}
for _, pair in ipairs(rootFields) do
    if field(root, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {'RECORD'}
    end
end
local commonFields = {
    {'fanoutId', 1}, {'schedulerQualifier', 18}, {'rootRunId', 19}, {'workerName', 23},
    {'contractRevision', 24}, {'schemaId', 25}, {'wireCodec', 26}, {'shardTotal', 27},
}
for _, pair in ipairs(commonFields) do
    local expected = ARGV[pair[2]]
    if field(root, pair[1], #expected) ~= expected or field(shard, pair[1], #expected) ~= expected then
        return {'RECORD'}
    end
end
local cursor = integer(field(root, 'deliveryCursor', 16))
local snapshot = field(root, 'snapshotId', 32)
if field(root, 'failurePolicy', 32) ~= 'REASSIGN_ON_FAILURE' or not cursor or cursor <= seq or cursor > total
        or not snapshot or #snapshot ~= 32 or string.find(snapshot, '[^0-9a-f]') or field(shard, 'snapshotId', 32) ~= snapshot
        or field(shard, 'seq', 16) ~= ARGV[2] or field(shard, 'shardIndex', 16) ~= ARGV[2]
        or field(shard, 'executionKey', #ARGV[28]) ~= ARGV[28] or field(shard, 'protocolVersion', 16) ~= ARGV[29]
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') == 1 or redis.call('HEXISTS', root, 'deliveryPendingIndex') == 1
        or redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 1 or redis.call('HEXISTS', shard, 'cancelRequestedAt') == 1 then
    return {'RECORD'}
end

local member = ARGV[1] .. ':' .. ARGV[2]
local owner = field(shard, 'owner', 0) or ''
local lease = field(shard, 'leaseUntil', 16) or ''
local receiptScore, readyScore = redis.call('ZSCORE', receipts, member), redis.call('ZSCORE', ready, member)
local attempt = integer(field(shard, 'attempt', 16))
local fence = field(root, 'fence:' .. ARGV[2], 16)
local token = field(shard, 'attemptToken', 16) or ''
local startedAt = integer(field(shard, 'startedAt', 16))
-- 根 fence 保留旧尝试历史；主记录和租约索引都不得仍承载可续的执行权。
if owner ~= '' or (lease ~= '' and lease ~= '0') or redis.call('ZSCORE', leases, member)
        or (receiptScore and tonumber(receiptScore) ~= integer(field(shard, 'receiptDeadlineAt', 16)))
        or (readyScore and tonumber(readyScore) ~= integer(field(shard, 'startVisibleAt', 16)))
        or not attempt or attempt > 2147483647 or (attempt == 0 and (fence or token ~= '' or startedAt))
        or (attempt > 0 and ((integer(fence) or 0) <= 0 or not startedAt or (token ~= '' and fence ~= token))) or oversized then
    return {'RECORD'}
end

local acknowledge, remove = false, false
local messageId = ARGV[15]
if messageId ~= '' and redis.call('TYPE', inbox).ok == 'stream' then
    local messages = redis.call('XRANGE', inbox, messageId, messageId, 'COUNT', 1)
    if #messages ~= 0 then
        local expected = {fanoutId = ARGV[1], seq = ARGV[2], assignmentEpoch = ARGV[4], shardRunId = ARGV[30], schedulerQualifier = ARGV[18]}
        local row = messages[1]
        if row[1] ~= messageId or #row[2] ~= 10 then
            return {'RECORD'}
        end
        for index = 1, 10, 2 do
            local name = row[2][index]
            if expected[name] ~= row[2][index + 1] then
                return {'RECORD'}
            end
            expected[name] = nil
        end
        local groups = redis.call('XINFO', 'GROUPS', inbox)
        if #groups > 1024 then
            return {'RECORD'}
        end
        remove = true
        for _, group in ipairs(groups) do
            local name
            for index = 1, #group, 2 do
                if group[index] == 'name' then
                    name = group[index + 1]
                end
            end
            if type(name) ~= 'string' then
                return {'RECORD'}
            end
            if name == ARGV[8] then
                acknowledge = true
            else
                remove = false
            end
        end
    end
end

local targetNow, targetUntil, drift, budget, observed = integer(ARGV[31]), integer(ARGV[32]), integer(ARGV[33]), integer(ARGV[34]), integer(ARGV[35])
local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not targetNow or targetNow < 1 or not targetUntil or targetUntil <= targetNow or not drift or not budget or budget < 1 or budget > 30000
        or not observed or observed < 1 or not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < observed or now > maximum or now - targetNow < -drift or now - targetNow > budget + drift or (startedAt and startedAt > now) then
    return {'CLOCK_MISMATCH'}
end
if now >= targetUntil - drift then
    -- 先核桶内实际写入时刻；registry 旧观察不能在其活跃窗口已耗尽时发布新目标。
    return {'EXPIRED'}
end

-- 只退休已核实的旧消息，自有组可确认，外组持有的正文须保留。
if acknowledge then
    redis.call('XACK', inbox, ARGV[8], messageId)
end
if remove then
    redis.call('XDEL', inbox, messageId)
end
redis.call('ZREM', receipts, member)
redis.call('ZREM', ready, member)
redis.call('ZREM', leases, member)
redis.call('HDEL', shard, 'capacityDeferredAt', 'capacityRouteCount', 'capacityRouteBlockedAt')
-- 旧收件与截止责任全数退出后才公开下一代次。没有新消息键或执行权参与本次写入。
redis.call('HSET', shard, 'state', 'AWAITING_RECEIPT', 'targetNodeIdentity', ARGV[5], 'targetStartupId', ARGV[6],
    'targetHeartbeatRevision', ARGV[7], 'assignmentEpoch', ARGV[16], 'assignmentCount', ARGV[17], 'receiptRetryCount', '0',
    'readyWakeupCount', '0', 'owner', '', 'attemptToken', '', 'leaseUntil', '', 'inboxMessageId', '', 'receivedByExecutorId', '',
    'receivedAt', '', 'receiptDeadlineAt', '', 'startVisibleAt', '')
return {'OK', ARGV[16], ARGV[17], string.format('%.0f', now)}
