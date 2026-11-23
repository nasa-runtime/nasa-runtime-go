-- 业务作用：沿原待发窗口取得重建原首投计划所需的分片正文和创建账。
-- KEYS：原根，随后为按物理顺序派生的全部原分片。ARGV：根、游标、计划、原发布证明和读取上限。
-- 返回：规范计划字段及有界正文，或确定陈旧、未决、记录拒绝。本次读取不建立或修改收件责任。
local root = KEYS[1]
local maximum = 9007199254740991
local oversized = false

-- field 业务作用：在读取根控制和分片正文前限制长度，防止损坏记录扩大恢复预算。
-- 参数说明：
-- - key：已核对类型的原根或分片。
-- - name：协议已定义的字段或原批次摘要。
-- - limit：允许读取的最大字节数。
-- 返回：原文本或 nil，超量时不取值并登记拒绝。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：仅允许规范精确整数参与物理范围及正文预算裁决。
-- 参数说明：
-- - value：有界文本参数或原记录。
-- 返回：非负的共同精确整数，格式不成立时为 nil。
local function integer(value)
    if type(value) ~= 'string' or #value > 16 or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if not number or number > maximum or string.format('%.0f', number) ~= value then
        return nil
    end
    return number
end

local cursor, total = integer(ARGV[2]), integer(ARGV[3])
local aggregate, single = integer(ARGV[8]), integer(ARGV[9])
if #ARGV ~= 9 or not cursor or not total or cursor >= total or total > 1024 or #KEYS ~= total + 1
        or not aggregate or aggregate < 1 or aggregate > 33554432 or not single or single < 1 or single > aggregate then
    return {'RECORD'}
end
local kind = redis.call('TYPE', root).ok
if kind ~= 'hash' then
    return {kind == 'none' and 'STALE' or 'RECORD'}
end
if field(root, 'fanoutId', 32) ~= ARGV[1] or field(root, 'state', 32) ~= 'COMMITTED'
        or field(root, 'deliveryCursor', 16) ~= ARGV[2] or field(root, 'shardTotal', 16) ~= ARGV[3]
        or field(root, 'shardPlanDigest', 64) ~= ARGV[4] then
    return {oversized and 'RECORD' or 'STALE'}
end
-- 原实例可能只写入了部分收件。发现该责任时停止读取材料供新批写入，不推测其结局。
if redis.call('HEXISTS', root, 'deliveryPendingDigest') == 1
        or redis.call('HEXISTS', root, 'deliveryPendingIndex') == 1
        or redis.call('HEXISTS', root, 'cancelIntentDigest') == 1 then
    return {'UNSETTLED'}
end
if cursor == 0 then
    -- 已出现任一首投控制字段就保留给原未决责任，避免用空前缀重新开启同一批次。
    if redis.call('HEXISTS', root, 'deliveryPlanIntentDigest') == 1
            or redis.call('HEXISTS', root, 'deliveryRootProofDigest') == 1
            or redis.call('HEXISTS', root, 'deliveryRootProof') == 1 then
        return {'UNSETTLED'}
    end
elseif field(root, 'deliveryPlanIntentDigest', 64) ~= ARGV[5] or field(root, 'deliveryRootProofDigest', 64) ~= ARGV[6] then
    return {oversized and 'RECORD' or 'STALE'}
end
local create, payloadBytes = field(root, 'createTimeoutMs', 16), field(root, 'shardPlanPayloadBytes', 16)
local batchSizeText, batchCountText = field(root, 'shardPlanBatchSize', 16), field(root, 'shardPlanBatchCount', 16)
local batchSize, batchCount = integer(batchSizeText), integer(batchCountText)
if not integer(create) or integer(create) == 0 or not integer(payloadBytes) or not batchSize or batchSize < 1
        or batchSize > 1024 or batchCount ~= math.ceil(total / batchSize) or oversized then
    return {'RECORD'}
end
local markers = {}
for batch = 0, batchCount - 1 do
    local digest = field(root, 'shardBatch:' .. tostring(batch), 64)
    if not digest or #digest ~= 64 or not string.match(digest, '^[0-9a-f]+$') then
        return {'RECORD'}
    end
    markers[batch + 1] = digest
end
local bytes = 0
for seq = 0, total - 1 do
    local shard, number = KEYS[seq + 2], tostring(seq)
    if redis.call('TYPE', shard).ok ~= 'hash'
            or field(shard, 'fanoutId', 32) ~= ARGV[1] or field(shard, 'seq', 16) ~= number
            or field(shard, 'shardTotal', 16) ~= ARGV[3] or field(shard, 'shardPlanDigest', 64) ~= ARGV[4]
            or field(shard, 'shardBatchDigest', 64) ~= markers[math.floor(seq / batchSize) + 1]
            or field(shard, 'originExecutorId', #ARGV[7]) ~= ARGV[7]
            or redis.call('HEXISTS', shard, 'parameterPayload') ~= 1 then
        return {'RECORD'}
    end
    local length = redis.call('HSTRLEN', shard, 'parameterPayload')
    if length > single or length % 4 ~= 0 or bytes > aggregate - length then
        return {'RECORD'}
    end
    bytes = bytes + length
end
local payloads = {}
-- 先核对全批累计预算，再取正文用于复算原计划，历史分片的当前改派不会改变原参数。
for seq = 0, total - 1 do
    payloads[seq + 1] = redis.call('HGET', KEYS[seq + 2], 'parameterPayload')
end
return {'OK', create, payloadBytes, batchSizeText, batchCountText, markers, payloads}
