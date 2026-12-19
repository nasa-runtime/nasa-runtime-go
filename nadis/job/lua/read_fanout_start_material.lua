-- 业务作用：有界读取领取前原分片、根快照和已有执行时刻，不以历史观察授予租约。
-- KEYS为shard、root；ARGV前六项保留原分片读取合同，其后为rootRun、snapshot、Worker、revision、schema、codec、total。
-- 返回快照、原二十八字段投影、接收者和时刻、原创建合同、startedAt及容量等待时刻，改派代次附带根 fence。
local shard = currentShard()
if #shard == 0 then
    return {'ABSENT'}
end
if #shard ~= 28 then
    return shard
end
if redis.call('TYPE', KEYS[2]).ok ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
for _, pair in ipairs({
    {'state', 'COMMITTED'},
    {'schedulerQualifier', ARGV[2]},
    {'fanoutId', ARGV[4]},
    {'rootRunId', ARGV[7]},
    {'snapshotId', ARGV[8]},
    {'workerName', ARGV[9]},
    {'contractRevision', ARGV[10]},
    {'schemaId', ARGV[11]},
    {'wireCodec', ARGV[12]},
    {'shardTotal', ARGV[13]}
}) do
    if redis.call('HSTRLEN', KEYS[2], pair[1]) > string.len(pair[2])
            or redis.call('HGET', KEYS[2], pair[1]) ~= pair[2] then
        return {'IDENTITY_MISMATCH'}
    end
end
-- 先限制完整快照和新增接收字段，损坏成员数组不能扩大网络读取责任。
local size = redis.call('HSTRLEN', KEYS[2], 'snapshotPayload')
if size == 0 or size > 4194304
        or redis.call('HSTRLEN', KEYS[1], 'receivedByExecutorId') > 386
        or redis.call('HSTRLEN', KEYS[1], 'receivedAt') > 16
        or redis.call('HSTRLEN', KEYS[1], 'startedAt') > 16
        or redis.call('HSTRLEN', KEYS[1], 'capacityDeferredAt') > 16 then
    return {'LIMIT'}
end
local names = {'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy',
    'shardPlanDigest', 'shardPlanPayloadBytes', 'deliveryPlanIntentDigest'}
local limits = {16, 16, 32, 64, 16, 64}
for i, name in ipairs(names) do
    if redis.call('HSTRLEN', KEYS[2], name) > limits[i] then
        return {'LIMIT'}
    end
end
local material = {
    redis.call('HGET', KEYS[2], 'snapshotPayload'),
    shard,
    redis.call('HGET', KEYS[1], 'receivedByExecutorId'),
    redis.call('HGET', KEYS[1], 'receivedAt'),
    redis.call('HMGET', KEYS[2], unpack(names)),
    redis.call('HGET', KEYS[1], 'startedAt'),
    redis.call('HGET', KEYS[1], 'capacityDeferredAt')
}
if shard[14] ~= '0' then
    local name = 'fence:' .. ARGV[5]
    if redis.call('HSTRLEN', KEYS[2], name) > 16 then
        return {'LIMIT'}
    end
    material[8] = redis.call('HGET', KEYS[2], name) or ''
end
if shard[14] == '0' and redis.call('HEXISTS', KEYS[1], 'retryNotBefore') == 1 then
    if redis.call('HSTRLEN', KEYS[1], 'retryNotBefore') > 16 then
        return {'LIMIT'}
    end
    material[8] = redis.call('HGET', KEYS[1], 'retryNotBefore')
end
return material
