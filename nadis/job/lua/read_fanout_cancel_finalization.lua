-- 业务作用：在同次取消保护与全量分片观察中核对全部持久终态、逐类计数及控制索引退出，不以计数替代真实记录。
-- KEYS为root/watch/receipts/ready/leases及全量原序shard；ARGV沿用取消元数据计划，count必须等于total且cursor为零。
-- 返回原完整元数据及INDEXES_CLEAR标记，或单项确定拒绝；不修改marker、计数、索引、事件或根状态。
local allKeys = KEYS
local count = tonumber(ARGV[19])
if not count or count < 0 or count > 1024 or count ~= math.floor(count)
        or count ~= tonumber(ARGV[10]) or ARGV[18] ~= '0' or #allKeys ~= 5 + count then
    return {'LIMIT'}
end
local KEYS = {allKeys[1], allKeys[2]}
for index = 1, count do
    KEYS[index + 2] = allKeys[index + 5]
end
for index = 3, 5 do
    local kind = redis.call('TYPE', allKeys[index]).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', allKeys[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
for index = 6, #allKeys do
    if redis.call('TYPE', allKeys[index]).ok == 'hash' and redis.call('PTTL', allKeys[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end

-- observe 业务作用：复用同一取消保护、Action修订及分片身份观察，后续终态与索引判断不能跨越另一次Redis执行。
-- 参数说明: 无。
-- 返回：有界完整原控制投影或确定拒绝，不读取业务正文或授予执行权。
local function observe()
    -- CANCEL_METADATA_READER
end

local observed = observe()
if observed[1] ~= 'OK' then
    return observed
end
-- 已有最终意图不能由新只读证据绕过；部分事件或GC发布须保留原请求与未决责任，不重新取得另一份完成许可。
for _, name in ipairs({'cancelFinalizationIntentDigest', 'cancelFinalizationStartedAt',
        'cancelFinalizationCompletedDigest', 'cancelFinalizationCompletedAt', 'cancelFinalizationEventId'}) do
    if redis.call('HEXISTS', allKeys[1], name) == 1 then
        return {'STORAGE_MISMATCH'}
    end
end
-- 未完成根不能夹带既有回收或回填进度，新的终态证明不能据此重新延长旧保留窗口。
for _, name in ipairs({'expireAt', 'cleanupCursor', 'reconciledAt'}) do
    if redis.call('HSTRLEN', allKeys[1], name) > 16 then
        return {'LIMIT'}
    end
    local value = redis.call('HGET', allKeys[1], name)
    if value and value ~= '0' then
        return {'STORAGE_MISMATCH'}
    end
end
local categories = {
    SUCCEEDED = 1,
    FAILED = 2,
    DEAD = 3,
    SKIPPED = 4,
    CANCELLED = 5
}
local pendingStates = {
    AWAITING_RECEIPT = true,
    RECEIVED = true,
    RETRY_WAIT = true,
    AWAITING_CAPABILITY = true,
    RUNNING = true
}
local counts = {0, 0, 0, 0, 0}
local now = tonumber(observed[2])
for _, row in ipairs(observed[12]) do
    if row[1] ~= 'PRESENT' then
        return {'INCOMPLETE'}
    end
    local category = categories[row[9]]
    if not category then
        return {pendingStates[row[9]] and 'NOT_READY' or 'STORAGE_MISMATCH'}
    end
    local finished = row[19] and tonumber(row[19])
    if (row[12] and row[12] ~= '') or (row[13] and row[13] ~= '' and row[13] ~= '0')
            or not finished or finished <= 0 or finished > now
            or not string.match(row[19], '^[1-9][0-9]*$') or not row[20] or row[20] == '' then
        return {'STORAGE_MISMATCH'}
    end
    local member = ARGV[1] .. ':' .. row[2]
    -- 持久终态与租约/待执行索引必须同时成立，残留控制责任不能被计数掩盖。
    for index = 3, 5 do
        if redis.call('ZSCORE', allKeys[index], member) then
            return {'INDEX_MISMATCH'}
        end
    end
    counts[category] = counts[category] + 1
end
for index, value in ipairs(counts) do
    if tonumber(observed[index + 6]) ~= value then
        return {'COUNT_MISMATCH'}
    end
end
observed[14] = 'INDEXES_CLEAR'
return observed
