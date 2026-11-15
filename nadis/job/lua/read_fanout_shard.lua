-- 业务作用：先复验shard自身来源、协议和稳定身份，再有界原子读取原二十八字段，参数不承担通知信封的授权作用。
-- KEYS[1]为原批次桶的shard键；ARGV为总预算、source、协议、fanoutId、seq及executionKey。
-- 返回缺席空数组、LIMIT、STORAGE_MISMATCH、SOURCE_MISMATCH、PROTOCOL_MISMATCH、IDENTITY_MISMATCH或完整投影；不修改记录。
local current = redis.call('TYPE', KEYS[1]).ok
if current == 'none' then
    return {}
end
if current ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
-- 先封闭不属于本读取域的记录，不能为解释外来控制材料而取回大参数正文。
if redis.call('HSTRLEN', KEYS[1], 'schedulerQualifier') > 128 or redis.call('HSTRLEN', KEYS[1], 'protocolVersion') > 16 then
    return {'LIMIT'}
end
if redis.call('HGET', KEYS[1], 'schedulerQualifier') ~= ARGV[2] then
    return {'SOURCE_MISMATCH'}
end
if redis.call('HGET', KEYS[1], 'protocolVersion') ~= ARGV[3] then
    return {'PROTOCOL_MISMATCH'}
end
for _, identity in ipairs({{'fanoutId', ARGV[4], 32}, {'seq', ARGV[5], 16}, {'executionKey', ARGV[6], 512}}) do
    if redis.call('HSTRLEN', KEYS[1], identity[1]) > identity[3] then
        return {'LIMIT'}
    end
    if redis.call('HGET', KEYS[1], identity[1]) ~= identity[2] then
        return {'IDENTITY_MISMATCH'}
    end
end
local fields = {
    'fanoutId', 'rootRunId', 'snapshotId', 'workerName', 'contractRevision',
    'schemaId', 'wireCodec', 'shardIndex', 'shardTotal', 'seq', 'executionKey',
    'targetNodeIdentity', 'targetStartupId', 'assignmentEpoch', 'assignmentCount',
    'state', 'attempt', 'attemptToken', 'owner', 'leaseUntil', 'parameterPayload',
    'inboxMessageId', 'receiptRetryCount', 'readyWakeupCount', 'originExecutorId',
    'receiptDeadlineAt', 'startVisibleAt', 'targetHeartbeatRevision'
}
local limits = {
    32, 32, 32, 128, 16, 1024, 8, 16, 16, 16, 512,
    257, 128, 16, 16, 32, 16, 16, 1024, 16, 22369624,
    41, 16, 16, 386, 16, 16, 16
}
local limit = tonumber(ARGV[1])
local total = 0
for index, field in ipairs(fields) do
    local size = redis.call('HSTRLEN', KEYS[1], field)
    -- 预检和HMGET保持同一原子观察，避免并发写者在检查后扩大参数或更换assignment。
    if size > limits[index] or size > limit - total then
        return {'LIMIT'}
    end
    total = total + size
end
return redis.call('HMGET', KEYS[1], unpack(fields))
