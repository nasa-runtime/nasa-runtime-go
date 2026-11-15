-- 业务作用：在单个Run HASH内先核对读取总预算，再原子读取固定二十一个观测字段。
-- KEYS[1]为原布局的Run键，ARGV[1]为调用方固定的总字节上限。
-- 返回：记录缺席为空数组，超量为LIMIT，其余按共同投影顺序返回；读取不授予owner或attemptToken对应的执行权。

if redis.call('EXISTS', KEYS[1]) == 0 then
    return {}
end
local fields = {
    'runId', 'jobName', 'workerName', 'state', 'logicalFireAt', 'triggeredAt',
    'attempt', 'attemptToken', 'owner', 'leaseUntil', 'resultCode', 'resultSummary',
    'errorType', 'errorSummary', 'parameterPayload', 'schemaId', 'wireCodec',
    'fanoutId', 'snapshotId', 'rootAttempt', 'createDeadlineAt'
}
local limit = tonumber(ARGV[1])
local total = 0
for _, field in ipairs(fields) do
    local size = redis.call('HSTRLEN', KEYS[1], field)
    -- 预算与HMGET处于同一脚本，不能让并发写者在预检后扩大实际响应。
    if size > limit - total then
        return {'LIMIT'}
    end
    total = total + size
end
return redis.call('HMGET', KEYS[1], unpack(fields))
