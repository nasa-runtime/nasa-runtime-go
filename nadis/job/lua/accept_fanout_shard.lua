-- 业务作用：在完整原消息、分配、当前材料和有限跨槽证明成立后，持久确认接收并最后发送原回执信号。
-- KEYS前五项为root、shard、receipts、ready、receiptChannel，随后为inbox、notify、watch、completion、leases。
-- ARGV前十二项保留原接收合同，末项为不超过32MiB的同次完整材料；确定拒绝均发生在首写之前。
if #KEYS ~= 10 or #ARGV ~= 13 or string.len(ARGV[13]) > 33554432 then
    return {'LIMIT'}
end
local p = cjson.decode(ARGV[13])
local maximum = 9007199254740991
local failure

-- field 业务作用：在读原控制字段或正文前限制字节数，异常字段不能扩张最终裁决的内存责任。
-- 参数说明：
-- - key：已确认类型的原HASH。
-- - name：本阶段明确读取的固定字段。
-- - limit：该字段允许的原字节预算。
-- 返回：原文本或缺席nil；超量记录LIMIT，不写入或补值。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：仅让规范共同整数进入游标与时间关系，避免空值、科学记数或浮点截断成为接收证据。
-- 参数说明：
-- - text：有界规范十进制文本。
-- - zero：业务字段是否明确允许零值。
-- 返回：精确合法整数；其它材料返回nil，不改变当前状态。
local function integer(text, zero)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (not zero and value == 0)
            or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

-- component 业务作用：兼容原生TIME文本及数值组件，同时限制精确时钟解释的接受域。
-- 参数说明：
-- - value：本次原生秒或微秒组件。
-- - limit：原生文本长度上限。
-- - padded：微秒允许原生零填充。
-- 返回：非负整数；非法类型、小数或文本返回nil，不以本地时钟补值。
local function component(value, limit, padded)
    if type(value) == 'string' then
        if #value == 0 or #value > limit or not string.match(value, '^[0-9]+$')
                or (not padded and #value > 1 and string.sub(value, 1, 1) == '0') then
            return nil
        end
        value = tonumber(value)
    elseif type(value) ~= 'number' then
        return nil
    end
    if not value or value < 0 or value % 1 ~= 0 then
        return nil
    end
    return value
end

local root, shard, receipts, ready = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
for _, pair in ipairs({{root, 'hash'}, {shard, 'hash'}, {KEYS[6], 'stream'}, {KEYS[8], 'zset'}, {KEYS[9], 'stream'}}) do
    if redis.call('TYPE', pair[1]).ok ~= pair[2] then
        return {'STORAGE_MISMATCH'}
    end
end
for _, key in ipairs({receipts, ready, KEYS[10]}) do
    local kind = redis.call('TYPE', key).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
end
if ARGV[7] ~= 'PUBLISH' and ARGV[7] ~= 'SPUBLISH' then
    return {'CONTRACT_MISMATCH'}
end
local stamp = redis.call('TIME')
if type(stamp) ~= 'table' or #stamp ~= 2 then
    return {'CLOCK_MISMATCH'}
end
local seconds, micros = component(stamp[1], 13, false), component(stamp[2], 6, true)
if not seconds or not micros or micros >= 1000000 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local rootNow, targetNow = integer(p.RootNow, false), integer(p.TargetNow, false)
local untilAt, wait = integer(p.TargetUntil, false), integer(p.WaitDeadline, false)
local committed = integer(p.CommittedAt, false)
local delay = integer(ARGV[6], false)
if now <= 0 or now > maximum or now % 1 ~= 0 or not rootNow or not targetNow or not untilAt or not wait
        or not committed or not delay or not p.ProofBudget or p.ProofBudget <= 0 or p.ProofBudget > 30000
        or not p.Drift or p.Drift < 0 or p.Drift % 1 ~= 0
        or now < rootNow - p.Drift or now - rootNow > p.ProofBudget + p.Drift
        or now < targetNow - p.Drift or now - targetNow > p.ProofBudget + p.Drift
        or now < committed or now > maximum - delay then
    return {'CLOCK_MISMATCH'}
end
-- 历史观察不能续期；任一原权威截止到达后，即使分片仍AWAITING也不能建立新的接收承诺。
if now >= wait or now >= untilAt then
    return {'DEADLINE_EXPIRED'}
end
if field(root, 'state', 32) ~= 'COMMITTED' then
    return {failure or 'STATE_MISMATCH'}
end
for name, expected in pairs(p.Root) do
    if field(root, name, string.len(expected)) ~= expected then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
if field(root, 'snapshotPayload', string.len(p.Snapshot)) ~= p.Snapshot
        or field(root, 'deliveryRootProof', 16384) ~= p.Proof
        or field(root, 'deliveryRootProofDigest', 64) ~= p.ProofDigest
        or redis.call('HEXISTS', root, 'deliveryPendingIndex') ~= 0
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') ~= 0 then
    return {failure or 'INTENT_MISMATCH'}
end
local cursor = integer(field(root, 'deliveryCursor', 16), false)
local total, batch = p.Total, p.BatchSize
local seq = integer(ARGV[2], true)
if not cursor or not seq or not total or total < 1 or total > 1024 or total % 1 ~= 0
        or not batch or batch < 1 or batch > 1024 or batch % 1 ~= 0
        or cursor < p.MinimumCursor or cursor <= seq or cursor > total
        or (cursor ~= total and cursor % batch ~= 0) then
    return {'INCOMPLETE'}
end
local batches = math.floor((total - 1) / batch) + 1
local published = math.floor((cursor - 1) / batch) + 1
if redis.call('HLEN', root) ~= 38 + batches + 3 + published then
    return {'STORAGE_MISMATCH'}
end
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    if integer(field(root, name, 16), true) ~= 0 then
        return {failure or 'STATE_MISMATCH'}
    end
end
local created = integer(field(root, 'createdAt', 16), false)
if not created or created > committed or integer(field(root, 'createdShardCount', 16), false) ~= total
        or field(root, 'committedAt', 16) ~= p.CommittedAt
        or field(root, 'commitPreparedAt', 16) ~= p.CommittedAt
        or field(root, 'nextWatchAt', 16) ~= p.CommittedAt
        or field(root, 'commitEventId', 41) ~= p.CompletionID
        or tonumber(redis.call('ZSCORE', KEYS[8], ARGV[1])) ~= committed then
    return {failure or 'STORAGE_MISMATCH'}
end
local events = redis.call('XRANGE', KEYS[9], p.CompletionID, p.CompletionID, 'COUNT', 1)
local event = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', p.Root.rootRunId,
    'commitIntentDigest', p.Root.commitIntentDigest, 'shardPlanDigest', p.Root.shardPlanDigest}
if #events ~= 1 or events[1][1] ~= p.CompletionID or #events[1][2] ~= #event then
    return {'STORAGE_MISMATCH'}
end
for i, value in ipairs(event) do
    if events[1][2][i] ~= value then
        return {'STORAGE_MISMATCH'}
    end
end
local batchIndex = math.floor(seq / batch)
local batchDigest = field(root, 'shardBatch:' .. tostring(batchIndex), 64)
if not batchDigest or #batchDigest ~= 64 or not string.match(batchDigest, '^[0-9a-f]+$') then
    return {failure or 'INTENT_MISMATCH'}
end
for name, expected in pairs(p.Shard) do
    if field(shard, name, string.len(expected)) ~= expected then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
if field(shard, 'state', 32) ~= p.SeenState
        or field(shard, 'parameterPayload', string.len(p.ParameterPayload)) ~= p.ParameterPayload
        or field(shard, 'shardPlanDigest', 64) ~= p.Root.shardPlanDigest
        or field(shard, 'shardBatchDigest', 64) ~= batchDigest then
    return {failure or 'IDENTITY_MISMATCH'}
end
local marker = field(root, 'deliveryBatch:' .. tostring(batchIndex), 131072)
if not marker then
    return {failure or 'INCOMPLETE'}
end
local decoded, ledger = pcall(cjson.decode, marker)
if not decoded or type(ledger) ~= 'table' or #ledger ~= 5 or type(ledger[1]) ~= 'string'
        or #ledger[1] ~= 64 or not string.match(ledger[1], '^[0-9a-f]+$')
        or type(ledger[5]) ~= 'table' or cjson.encode(ledger) ~= marker then
    return {'INTENT_MISMATCH'}
end
local deliveredAt, receiptDeadline = integer(ledger[2], false), integer(ledger[3], false)
local finish = integer(ledger[4], false)
local timeout = integer(p.Root.fanoutReceiptTimeoutMs, false)
local begin = batchIndex * batch
if not deliveredAt or not receiptDeadline or not finish or not timeout or deliveredAt < committed or deliveredAt > now
        or deliveredAt > maximum - timeout or receiptDeadline ~= deliveredAt + timeout
        or finish ~= math.min(begin + batch, total) or #ledger[5] ~= finish - begin or finish > cursor
        or ledger[5][seq - begin + 1] ~= p.Shard.inboxMessageId or ledger[3] ~= p.Shard.receiptDeadlineAt then
    return {'INTENT_MISMATCH'}
end
local messages = redis.call('XRANGE', KEYS[6], p.Shard.inboxMessageId, p.Shard.inboxMessageId, 'COUNT', 1)
local message = {'fanoutId', ARGV[1], 'seq', ARGV[2], 'assignmentEpoch', ARGV[5],
    'shardRunId', p.ShardRunID, 'schedulerQualifier', ARGV[8]}
if #messages ~= 1 or messages[1][1] ~= p.Shard.inboxMessageId or #messages[1][2] ~= 10 then
    return {'STORAGE_MISMATCH'}
end
for i, value in ipairs(message) do
    if value and messages[1][2][i] ~= value then
        return {'STORAGE_MISMATCH'}
    end
end
local shardRun = messages[1][2][8]
if type(shardRun) ~= 'string' or #shardRun ~= 32 or not string.match(shardRun, '^[0-9a-f]+$') then
    return {'STORAGE_MISMATCH'}
end
local member = ARGV[1] .. ':' .. ARGV[2]
local receipt = redis.call('ZSCORE', receipts, member)
local readyScore = redis.call('ZSCORE', ready, member)
if redis.call('ZSCORE', KEYS[10], member) then
    return {'STATE_MISMATCH'}
end
local at, visible = now, now + delay
if p.SeenState == 'AWAITING_RECEIPT' then
    if tonumber(receipt) ~= receiptDeadline or readyScore or redis.call('HLEN', shard) ~= 28 then
        return {'STORAGE_MISMATCH'}
    end
elseif p.SeenState == 'RECEIVED' then
    at, visible = integer(p.ReceivedAt, false), integer(p.StartVisibleAt, false)
    -- 严格采用必须复验完整当前接收事实，不沿原弱状态早退跳过目标、消息、合同或索引。
    if not at or not visible or at < deliveredAt or at > now or at > maximum - delay or visible ~= at + delay
            or p.ReceivedBy ~= ARGV[4] or field(shard, 'receivedByExecutorId', 386) ~= p.ReceivedBy
            or field(shard, 'receivedAt', 16) ~= p.ReceivedAt or field(shard, 'startVisibleAt', 16) ~= p.StartVisibleAt
            or receipt or tonumber(readyScore) ~= visible or redis.call('HLEN', shard) ~= 31 then
        return {failure or 'STORAGE_MISMATCH'}
    end
else
    return {'STATE_MISMATCH'}
end
local remaining = math.max(wait, visible) - now
for _, key in ipairs({root, shard, receipts, ready, KEYS[6], KEYS[8], KEYS[9], KEYS[10]}) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl ~= -2 and ttl <= remaining then
        return {'RETENTION_LIMIT'}
    end
end
if failure then
    return {failure}
end
local nowText, atText, visibleText = string.format('%.0f', now), string.format('%.0f', at), string.format('%.0f', visible)
if p.SeenState == 'RECEIVED' then
    return {'ADOPTED', nowText, atText, visibleText}
end
-- 首写之后任何异常均保留未知责任；先持久完整接收，再撤receipt、建立ready，最后才开放回执信号。
redis.call('HSET', shard, 'state', 'RECEIVED', 'receivedByExecutorId', ARGV[4],
    'receivedAt', atText, 'startVisibleAt', visibleText)
redis.call('ZREM', receipts, member)
redis.call('ZADD', ready, visibleText, member)
redis.call(ARGV[7], KEYS[5], ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[5] .. '|RECEIVED')
return {'OK', nowText, atText, visibleText}
