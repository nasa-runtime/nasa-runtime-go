-- 业务作用：在单个Fanout根HASH内先核对固定字段预算，再原子读取跨监视器控制投影。
-- KEYS[1]为原批次桶的根键，ARGV[1]为调用方冻结的总字节上限。
-- 返回缺席空数组、STORAGE_MISMATCH、LIMIT或原二十三字段；不读取快照载荷、不修改根或授予监视器控制权。
local current = redis.call('TYPE', KEYS[1]).ok
if current == 'none' then
    return {}
end
if current ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
-- 缺席保护只占住旧创建的原键。无物理分桶可供投递、取消或读取；损坏的保护仍作为记录拒绝。
local absentTimeout = redis.call('HEXISTS', KEYS[1], 'nativeAbsentCreationTimeoutAt')
local absentDeletion = redis.call('HEXISTS', KEYS[1], 'nativeAbsentCreationDeletedAt')
if absentTimeout + absentDeletion > 0 then
    local ending = string.sub(KEYS[1], -32)
    local fields = 15 + redis.call('HEXISTS', KEYS[1], 'reconciledAt')
    local phase = absentDeletion == 1 and 'CANCELLED' or 'FAILED'
    if absentTimeout + absentDeletion ~= 1 or redis.call('HLEN', KEYS[1]) ~= fields or redis.call('PTTL', KEYS[1]) ~= -1
            or redis.call('HSTRLEN', KEYS[1], 'fanoutId') ~= 32 or redis.call('HGET', KEYS[1], 'fanoutId') ~= ending
            or redis.call('HSTRLEN', KEYS[1], 'state') ~= #phase or redis.call('HGET', KEYS[1], 'state') ~= phase
            or redis.call('HSTRLEN', KEYS[1], 'expireAt') ~= 16 or redis.call('HGET', KEYS[1], 'expireAt') ~= '9007199254740991'
            or redis.call('HEXISTS', KEYS[1], 'snapshotId') == 1 then
        return {'STORAGE_MISMATCH'}
    end
    return {}
end
local fields = {
    'fanoutId', 'state', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'deliveryCursor', 'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries',
    'failurePolicy', 'expireAt', 'cleanupCursor', 'reconciledAt', 'cancelReason',
    'capabilityCursor', 'cancelCursor', 'createDeadlineAt', 'schedulerQualifier'
}
local limits = {
    32, 16, 32, 16, 128, 16,
    128, 16, 1024, 8, 16, 16, 16, 16,
    32, 16, 16, 16, 4096, 16, 16, 16, 128
}
local limit = tonumber(ARGV[1])
local total = 0
for index, field in ipairs(fields) do
    local size = redis.call('HSTRLEN', KEYS[1], field)
    -- 预检和正文读取必须属于同一原子观察，不能让并发写者在检查后扩大实际响应。
    if size > limits[index] or size > limit - total then
        return {'LIMIT'}
    end
    total = total + size
end
return redis.call('HMGET', KEYS[1], unpack(fields))
