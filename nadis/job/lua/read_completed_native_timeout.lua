-- 业务作用：沿保留的原完成流事件读取普通超时已完整提交的同次尝试，过滤其它失败与半完成记录。
-- KEYS 为原运行和完成流，ARGV 为事件 ID、运行 ID、完成意图或原生标记以及同槽来源。
-- 返回：限定长度的原普通身份与物理范围；没有完整证据时返回空集。
local root = KEYS[1]
if ARGV[3] == 'NATIVE' then
    -- 原生完成事件没有 Go 意图摘要；同槽重读原事件、唯一运行身份、终态、原生结果摘要和完成时刻。
    local rows = redis.call('XRANGE', KEYS[2], ARGV[1], ARGV[1], 'COUNT', 1)
    local cells = rows[1] and rows[1][2]
    local stamp = redis.call('HGET', root, 'finishedAt')
    local due = tonumber(redis.call('HGET', root, 'createDeadlineAt'))
    local eventAt = tonumber(string.match(ARGV[1], '^(%d+)%-'))
    if not cells or #cells ~= 8 or cells[1] ~= 'runId' or cells[2] ~= ARGV[2] or cells[3] ~= 'state' or cells[4] ~= 'FAILED'
            or cells[5] ~= 'resultCode' or cells[6] ~= 'FAILED' or cells[7] ~= 'errorType' or cells[8] ~= 'FANOUT_CREATE_TIMEOUT'
            or not due or not tonumber(stamp) or tonumber(stamp) < due or not eventAt or eventAt < tonumber(stamp)
            or redis.call('HGET', root, 'resultSummary') ~= 'fanout root was not committed before create deadline'
            or redis.call('HGET', root, 'owner') ~= '' or redis.call('HEXISTS', root, 'fanoutOrdinaryFinishIntent') == 1
            or redis.call('HGET', root, 'rootAttempt') ~= redis.call('HGET', root, 'attempt') then
        return {}
    end
end
local names = {'fanoutOrdinaryFinishEvent', 'runId', 'fanoutOrdinaryFinishIntent', 'schedulerQualifier',
    'fanoutOrdinaryFinishCompleted', 'state', 'resultCode', 'errorType'}
local expected = {ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[3], 'FAILED', 'FAILED', 'FANOUT_CREATE_TIMEOUT'}
if ARGV[3] == 'NATIVE' then
    names = {'runId', 'schedulerQualifier', 'state', 'resultCode', 'errorType'}
    expected = {ARGV[2], ARGV[4], 'FAILED', 'FAILED', 'FANOUT_CREATE_TIMEOUT'}
end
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
local result = redis.call('HMGET', root, unpack(fields))
if ARGV[3] == 'NATIVE' then
    result[7] = redis.call('HGET', root, 'finishedAt')
end
return result
