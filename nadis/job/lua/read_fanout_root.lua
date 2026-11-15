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
