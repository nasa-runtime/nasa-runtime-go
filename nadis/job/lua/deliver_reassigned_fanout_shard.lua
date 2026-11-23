-- 业务作用：为已提交根下当前改派代次建立可恢复收件消息，不推进首次投递游标。
-- KEYS 依次为 root、receipts、shard、目标 inbox、通知频道、ready、leases。
-- ARGV 为当前代次、原物理分片和 Worker 合同、目标、已观察回执及原根冻结策略。
-- 返回：新消息或已有完整消息的同代次定位；半写状态拒绝隐式补写或重发。
local maximum = 9007199254740991
local root, receipts, shard, inbox, notify, ready, leases = unpack(KEYS)
if #KEYS ~= 7 or #ARGV ~= 26 or (ARGV[6] ~= 'PUBLISH' and ARGV[6] ~= 'SPUBLISH') then
    return {'RECORD'}
end
local failure = false

-- field 业务作用：只读取本次投递所需的控制字段，不读取业务参数和快照。
-- 参数说明：
-- - key：已经确认类型的原 HASH。
-- - name：固定控制字段名。
-- - limit：字段字节上限。
-- 返回：原有界文本；超量置失败，最终不得发布任何收件消息。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- streamId 业务作用：识别当前收件流的精确坐标，不把非法数字交给 XRANGE。
-- 参数说明：
-- - id：原持久收件消息 ID。
-- 返回：两段均为规范 uint64 且不为零 ID 时为 true。
local function streamId(id)
    if type(id) ~= 'string' or id == '0-0' or #id > 41 then
        return false
    end
    local left, right = string.match(id, '^([0-9]+)%-([0-9]+)$')
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or #part > 20 or (#part > 1 and string.sub(part, 1, 1) == '0')
                or (#part == 20 and part > '18446744073709551615') then
            return false
        end
    end
    return true
end

-- PENDING_REASSIGNMENT

local seq, epoch, timeout, total = reassignmentInteger(ARGV[2]), reassignmentInteger(ARGV[3]), reassignmentInteger(ARGV[5]), reassignmentInteger(ARGV[17])
if not seq or not epoch or epoch < 1 or not timeout or timeout < 1 or not total or seq >= total or total > 1024 then
    return {'RECORD'}
end
for _, coordinate in ipairs({{root, 'hash'}, {receipts, 'zset'}, {shard, 'hash'}, {inbox, 'stream'}, {ready, 'zset'}, {leases, 'zset'}}) do
    local kind = redis.call('TYPE', coordinate[1]).ok
    if kind ~= 'none' and kind ~= coordinate[2] then
        return {'RECORD'}
    end
    if kind == 'none' and coordinate[2] == 'hash' then
        return {'STALE'}
    end
end
local rootState = field(root, 'state', 20)
-- 活跃根和当前目标代次同时成立才允许发布，取消、旧目标和被领取的分片不得重新出现收件消息。
if (rootState ~= 'COMMITTED' and rootState ~= 'WAITING_CHILDREN') or field(shard, 'state', 20) ~= 'AWAITING_RECEIPT'
        or field(shard, 'assignmentEpoch', 16) ~= ARGV[3] or field(shard, 'targetNodeIdentity', 257) ~= ARGV[20]
        or field(shard, 'targetStartupId', 128) ~= ARGV[21] or field(shard, 'targetHeartbeatRevision', 16) ~= ARGV[22]
        or field(shard, 'assignmentCount', 16) ~= ARGV[23] or redis.call('HEXISTS', root, 'cancelIntentDigest') == 1 then
    return {failure and 'RECORD' or 'STALE'}
end
if redis.call('HEXISTS', shard, 'fanoutRedeliveryPending') == 1
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') == 1 or redis.call('HEXISTS', root, 'deliveryPendingIndex') == 1
        or redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 1 then
    -- 旧未决可能已经创建真实 Stream 消息，禁止从缺回执重新发送或覆盖精确证据。
    return {'INCOMPLETE'}
end
for _, pair in ipairs({{'rootAttempt', 9}, {'rootJobName', 10}, {'rootScheduleShard', 11}, {'fanoutReceiptTimeoutMs', 5}}) do
    if field(root, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {'RECORD'}
    end
end
local common = {
    {'fanoutId', 1}, {'schedulerQualifier', 7}, {'rootRunId', 8}, {'snapshotId', 12},
    {'workerName', 13}, {'contractRevision', 14}, {'schemaId', 15}, {'wireCodec', 16}, {'shardTotal', 17},
}
for _, pair in ipairs(common) do
    local expected = ARGV[pair[2]]
    if field(root, pair[1], #expected) ~= expected or field(shard, pair[1], #expected) ~= expected then
        return {'RECORD'}
    end
end
local cursor = reassignmentInteger(field(root, 'deliveryCursor', 16))
local committed = reassignmentInteger(field(root, 'committedAt', 16))
if not cursor or cursor <= seq or cursor > total or not committed or committed < 1
        or field(root, 'failurePolicy', 32) ~= ARGV[26] or field(shard, 'protocolVersion', 16) ~= ARGV[19]
        or field(shard, 'seq', 16) ~= ARGV[2] or field(shard, 'shardIndex', 16) ~= ARGV[2]
        or field(shard, 'executionKey', #ARGV[18]) ~= ARGV[18] or redis.call('HEXISTS', shard, 'cancelRequestedAt') == 1 then
    return {'RECORD'}
end
for _, name in ipairs({'originExecutorId', 'parameterPayload'}) do
    if redis.call('HEXISTS', shard, name) ~= 1 then
        return {'RECORD'}
    end
end

local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < committed or now > maximum - timeout then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
local member = ARGV[1] .. ':' .. ARGV[2]
local fenceText = field(root, 'fence:' .. ARGV[2], 16)
local fence = reassignmentInteger(fenceText)
local receiptLimit = reassignmentInteger(field(root, 'fanoutReceiptMaxRetries', 16))
if (fenceText and (not fence or fence < 1)) or not reassignedHandoff(shard, ARGV[26], epoch, fence, now, committed, timeout, receiptLimit,
        redis.call('ZSCORE', receipts, member), redis.call('ZSCORE', ready, member), redis.call('ZSCORE', leases, member)) then
    return {'RECORD'}
end

local id = field(shard, 'inboxMessageId', 41)
local deadline = field(shard, 'receiptDeadlineAt', 16)
if ARGV[24] ~= '' and (id ~= ARGV[24] or deadline ~= ARGV[25]) then
    return {'STALE'}
end
local horizon = id ~= '' and math.max(now, tonumber(deadline)) or now + timeout
for _, key in ipairs({root, receipts, shard, inbox}) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl ~= -2 and ttl <= horizon - now then
        return {'RECORD'}
    end
end
local envelope = {'fanoutId', ARGV[1], 'seq', ARGV[2], 'assignmentEpoch', ARGV[3], 'shardRunId', ARGV[4], 'schedulerQualifier', ARGV[7]}
if id ~= '' then
    if tonumber(deadline) - timeout < committed then
        return {'RECORD'}
    end
    local rows = redis.call('XRANGE', inbox, id, id, 'COUNT', 1)
    if #rows ~= 1 or rows[1][1] ~= id or #rows[1][2] ~= #envelope then
        return {'RECORD'}
    end
    for index, expected in ipairs(envelope) do
        if rows[1][2][index] ~= expected then
            return {'RECORD'}
        end
    end
    return {'ADOPTED', ARGV[3], id, deadline, nowText}
end
if redis.call('TYPE', inbox).ok == 'stream' then
    local stream = redis.call('XINFO', 'STREAM', inbox)
    for index = 1, #stream, 2 do
        if stream[index] == 'last-generated-id' and stream[index + 1] == '18446744073709551615-18446744073709551615' then
            return {'RECORD'}
        end
    end
end

-- 持久发布之前先保留当前代次未决标记。中断的部分消息必须保留给原调用观察，不能被覆盖或当作新请求。
redis.call('HSET', shard, 'fanoutRedeliveryPending', ARGV[3])
id = redis.call('XADD', inbox, '*', unpack(envelope))
deadline = string.format('%.0f', now + timeout)
redis.call('HSET', shard, 'inboxMessageId', id, 'receiptDeadlineAt', deadline)
redis.call('ZADD', receipts, deadline, member)
redis.call('HDEL', shard, 'fanoutRedeliveryPending')
-- 完整持久回执已经存在后才开放通知；通知响应不决定本次消息和索引是否存在。
redis.call(ARGV[6], notify, ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[3] .. '|' .. id)
return {'OK', ARGV[3], id, deadline, nowText}
