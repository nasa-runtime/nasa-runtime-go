-- 业务作用：在同桶当前观察中读取原根快照和接收字段，分片来源与正文预算先由原完整读取门禁确认。
-- KEYS为shard、root；ARGV前六项保留原分片读取合同，其后为rootRun、snapshot、Worker、revision、schema、codec、total。
-- 返回快照、原二十八字段、接收者和时刻及原创建合同字段；不写记录、建立marker或授予接收权。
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
        or redis.call('HSTRLEN', KEYS[1], 'receivedAt') > 16 then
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
return {
    redis.call('HGET', KEYS[2], 'snapshotPayload'),
    shard,
    redis.call('HGET', KEYS[1], 'receivedByExecutorId'),
    redis.call('HGET', KEYS[1], 'receivedAt'),
    redis.call('HMGET', KEYS[2], unpack(names))
}
