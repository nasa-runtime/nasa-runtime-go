-- 业务作用：沿保留的原完成流事件读取普通超时已完整提交的同次尝试，过滤其它失败与半完成记录。
-- KEYS[1] 为原运行；ARGV 为事件 ID、运行 ID、普通完成意图与同槽来源。
-- 返回：限定长度的原普通身份与物理范围；没有完整证据时返回空集。
local root = KEYS[1]
local names = {'fanoutOrdinaryFinishEvent', 'runId', 'fanoutOrdinaryFinishIntent', 'schedulerQualifier',
    'fanoutOrdinaryFinishCompleted', 'state', 'resultCode', 'errorType'}
local expected = {ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[3], 'FAILED', 'FAILED', 'FANOUT_CREATE_TIMEOUT'}
for i, name in ipairs(names) do
    if redis.call('HSTRLEN', root, name) ~= #expected[i] or redis.call('HGET', root, name) ~= expected[i] then
        return {}
    end
end
local fields = {'jobName', 'rootAttempt', 'shardTotal', 'createDeadlineAt', 'snapshotId', 'fanoutId'}
local limits = {128, 10, 4, 16, 32, 32}
for i, name in ipairs(fields) do
    if redis.call('HSTRLEN', root, name) > limits[i] then
        return {}
    end
end
return redis.call('HMGET', root, unpack(fields))
