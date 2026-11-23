-- 业务作用：只读恢复已提交 Fanout 根的首投账和下一段仍未建立收件的原始分片定位。
-- KEYS：根、watch、完成流、收件/Ready/租约索引，随后为下一原批次的固定分片。
-- ARGV：根身份、业务合同、实际首投游标、配置中的批次上限以及观察或投递用途。
-- 返回：确定提交证据、已发前缀与下一批，或当前陈旧、结束或记录拒绝。不发布消息或移动责任。
local maximum = 9007199254740991
local oversized = false

-- field 业务作用：只读取固定并有上限的原控制字段，畸形记录不能扩大读取预算。
-- 参数说明：
-- - key：已经确认类型的原 HASH。
-- - name：当前协议字段或按有界序号推导的标记。
-- - limit：该字段可读取的最大字节数。
-- 返回：原文本或 nil，超限记录拒绝，不拉取该值。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：限制持久坐标、时刻和游标在共同精确整数域。
-- 参数说明：
-- - text：有界原参数或字段文本。
-- 返回：规范非负整数，格式或上限不符时为 nil。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

-- hex 业务作用：检查原提交、分片计划和快照的规范身份文本。
-- 参数说明：
-- - text：原有界摘要或身份。
-- - size：协议规定的完整文本长度。
-- 返回：规范小写十六进制为真。
local function hex(text, size)
    return type(text) == 'string' and #text == size and string.match(text, '^[0-9a-f]+$') ~= nil
end

-- streamId 业务作用：只允许规范 Stream 原生坐标进入提交事件或首投账。
-- 参数说明：
-- - text：原消息或完成事件的实际坐标。
-- 返回：合法的非零双 uint64 文本为真，超限时拒绝而不使用浮点截断。
local function streamId(text)
    if type(text) ~= 'string' or #text > 41 or text == '0-0' then
        return false
    end
    local left, right = string.match(text, '^([0-9]+)%-([0-9]+)$')
    if not left then
        return false
    end
    for _, part in ipairs({left, right}) do
        if (#part > 1 and string.sub(part, 1, 1) == '0') or #part > 20
                or (#part == 20 and part > '18446744073709551615') then
            return false
        end
    end
    return true
end

local total, cursor, limit = integer(ARGV[11]), integer(ARGV[12]), integer(ARGV[13])
local mode = ARGV[14]
if #ARGV ~= 14 or (mode ~= 'observe' and mode ~= 'deliver') or not total or total < 1 or total > 1024 or not cursor or cursor > total
        or not limit or limit < 1 or limit > 1024 or #KEYS ~= 6 + math.min(limit, total - cursor) then
    return {'LIMIT'}
end
local root, watch, completion, receipts, ready, leases = unpack(KEYS)
local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {'STALE'}
end
if kind ~= 'hash' then
    return {'RECORD'}
end
-- 另一种首投合同由原持久入口处理；发现任一当前账字段就执行完整核查，避免跳过半写记录。
if mode == 'deliver' and field(root, 'fanoutId', #ARGV[1]) == ARGV[1]
        and redis.call('HEXISTS', root, 'rootPrepareIntentDigest') == 0
        and redis.call('HEXISTS', root, 'beginIntentDigest') == 0
        and redis.call('HEXISTS', root, 'commitIntentDigest') == 0
        and redis.call('HEXISTS', root, 'shardPlanDigest') == 0
        and redis.call('HEXISTS', root, 'deliveryPendingIndex') == 0
        and redis.call('HEXISTS', root, 'deliveryPendingDigest') == 0
        and redis.call('HEXISTS', root, 'deliveryRootProof') == 0
        and redis.call('HEXISTS', root, 'deliveryRootProofDigest') == 0
        and redis.call('HEXISTS', root, 'deliveryPlanIntentDigest') == 0
        and redis.call('HEXISTS', root, 'cancelIntentDigest') == 0 then
    return {'CONTRACT'}
end
for index, expected in ipairs({'zset', 'stream', 'zset', 'zset', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[index + 1]).ok
    if actual ~= expected and (index < 3 or actual ~= 'none') then
        return {'RECORD'}
    end
end
local state = field(root, 'state', 32)
if state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN' then
    return {oversized and 'RECORD' or 'STALE'}
end
local rootFields = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal', 'deliveryCursor'}
for index, name in ipairs(rootFields) do
    if field(root, name, #ARGV[index]) ~= ARGV[index] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
-- 部分发布和取消都持有其它责任，缺少收件不能将它们解释成可重放的投递批次。
for _, name in ipairs({'deliveryPendingIndex', 'deliveryPendingDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'UNSETTLED'}
    end
end
if cursor < total and cursor % limit ~= 0 then
    return {'RECORD'}
end
local nextWatch = integer(field(root, 'nextWatchAt', 16))
local committed = field(root, 'committedAt', 16)
local commitAt = integer(committed)
local createAt = integer(field(root, 'createDeadlineAt', 16))
local prepared = field(root, 'rootPrepareIntentDigest', 64)
local began = field(root, 'beginIntentDigest', 64)
local commitDigest = field(root, 'commitIntentDigest', 64)
local plan = field(root, 'shardPlanDigest', 64)
local snapshot = field(root, 'snapshotId', 32)
local snapshotPayload = field(root, 'snapshotPayload', 2097152)
local eventId = field(root, 'commitEventId', 41)
local addSize = integer(field(root, 'shardPlanBatchSize', 16))
local addCount = integer(field(root, 'shardPlanBatchCount', 16))
local receiptTimeout = integer(field(root, 'fanoutReceiptTimeoutMs', 16))
local deliveryPlan = field(root, 'deliveryPlanIntentDigest', 64)
local proof = field(root, 'deliveryRootProof', 16384)
local proofDigest = field(root, 'deliveryRootProofDigest', 64)
if not hex(prepared, 64) or not hex(began, 64) or not hex(commitDigest, 64) or not hex(plan, 64) or not hex(snapshot, 32)
        or not streamId(eventId) or not commitAt or commitAt == 0 or not createAt or createAt <= commitAt
        or field(root, 'commitPreparedAt', 16) ~= committed or not nextWatch or nextWatch < commitAt
        or tonumber(redis.call('ZSCORE', watch, ARGV[1])) ~= nextWatch
        or not addSize or addSize < 1 or addSize > 1024 or addCount ~= math.ceil(total / addSize)
        or not receiptTimeout or receiptTimeout <= 0 or field(root, 'createdShardCount', 16) ~= ARGV[11]
        or not snapshotPayload or snapshotPayload == '' or oversized then
    return {'RECORD'}
end
if cursor == 0 then
    if deliveryPlan or proof or proofDigest then
        return {'UNSETTLED'}
    end
elseif not hex(deliveryPlan, 64) or not proof or #proof == 0 or not hex(proofDigest, 64) then
    return {'RECORD'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now > maximum or now < commitAt then
    return {'RECORD'}
end
local events = redis.call('XRANGE', completion, eventId, eventId, 'COUNT', 1)
local event = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[2],
    'commitIntentDigest', commitDigest, 'shardPlanDigest', plan}
if #events ~= 1 or events[1][1] ~= eventId or #events[1][2] ~= #event then
    return {'RECORD'}
end
for index, value in ipairs(event) do
    if events[1][2][index] ~= value then
        return {'RECORD'}
    end
end
local addMarkers = {}
for index = 0, addCount - 1 do
    local digest = field(root, 'shardBatch:' .. tostring(index), 64)
    if not hex(digest, 64) then
        return {'RECORD'}
    end
    addMarkers[index + 1] = digest
end
local previous, lastAt = {}, commitAt
for index = 0, math.ceil(cursor / limit) - 1 do
    local count = math.min(limit, total - index * limit)
    local marker = field(root, 'deliveryBatch:' .. tostring(index), 256 + 45 * limit)
    local parsed, batch = pcall(cjson.decode, marker or '')
    if not parsed or type(batch) ~= 'table' or #batch ~= 5 or not hex(batch[1], 64)
            or type(batch[5]) ~= 'table' or #batch[5] ~= count then
        return {'RECORD'}
    end
    local publishedAt, receipt = integer(batch[2]), integer(batch[3])
    if not publishedAt or publishedAt < lastAt or publishedAt > now or publishedAt > maximum - receiptTimeout
            or receipt ~= publishedAt + receiptTimeout or integer(batch[4]) ~= index * limit + count then
        return {'RECORD'}
    end
    for _, id in ipairs(batch[5]) do
        if not streamId(id) then
            return {'RECORD'}
        end
    end
    lastAt, previous[index + 1] = publishedAt, marker
end
-- 声称完成的游标仍须对应完整已发前缀，孤立总数不能掩盖最后一批缺席。
if cursor == total then
    return {'COMPLETE'}
end
if redis.call('HEXISTS', root, 'deliveryBatch:' .. tostring(cursor / limit)) == 1 then
    return {'UNSETTLED'}
end
local members = {}
for offset = 0, #KEYS - 7 do
    local shard, seq = KEYS[7 + offset], tostring(cursor + offset)
    local member = ARGV[1] .. ':' .. seq
    if redis.call('TYPE', shard).ok ~= 'hash' or redis.call('HLEN', shard) ~= 26
            or field(shard, 'fanoutId', 32) ~= ARGV[1] or field(shard, 'rootRunId', 32) ~= ARGV[2]
            or field(shard, 'schedulerQualifier', #ARGV[6]) ~= ARGV[6] or field(shard, 'workerName', #ARGV[7]) ~= ARGV[7]
            or field(shard, 'contractRevision', 16) ~= ARGV[8] or field(shard, 'schemaId', #ARGV[9]) ~= ARGV[9]
            or field(shard, 'wireCodec', #ARGV[10]) ~= ARGV[10] or field(shard, 'shardTotal', 16) ~= ARGV[11]
            or field(shard, 'seq', 16) ~= seq or field(shard, 'shardIndex', 16) ~= seq or field(shard, 'snapshotId', 32) ~= snapshot
            or field(shard, 'shardPlanDigest', 64) ~= plan
            or field(shard, 'shardBatchDigest', 64) ~= addMarkers[math.floor((cursor + offset) / addSize) + 1]
            or field(shard, 'state', 32) ~= 'AWAITING_RECEIPT' or field(shard, 'attempt', 1) ~= '0'
            or field(shard, 'assignmentEpoch', 1) ~= '0' or field(shard, 'assignmentCount', 1) ~= '1'
            or field(shard, 'receiptRetryCount', 1) ~= '0' or field(shard, 'readyWakeupCount', 1) ~= '0'
            or redis.call('HEXISTS', shard, 'inboxMessageId') == 1 or redis.call('HEXISTS', shard, 'receiptDeadlineAt') == 1
            or redis.call('ZSCORE', receipts, member) or redis.call('ZSCORE', ready, member) or redis.call('ZSCORE', leases, member) then
        return {'RECORD'}
    end
    local node = field(shard, 'targetNodeIdentity', 257)
    local startup = field(shard, 'targetStartupId', 128)
    local heartbeat = field(shard, 'targetHeartbeatRevision', 16)
    local execution = field(shard, 'executionKey', 512)
    local origin = field(shard, 'originExecutorId', 386)
    if not node or not startup or not execution or not origin or (integer(heartbeat) or 0) <= 0 or oversized then
        return {'RECORD'}
    end
    members[offset + 1] = {seq, node, startup, heartbeat, execution, origin}
end
return {'OK', string.format('%.0f', now), committed, string.format('%.0f', createAt), snapshot, eventId, prepared,
    began, commitDigest, plan, deliveryPlan or '', proof or '', proofDigest or '', previous, members, snapshotPayload}
