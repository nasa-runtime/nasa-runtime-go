-- 业务作用：在稳定Fanout桶建立完整冻结创建意图，沿普通根原截止建立watch，不为跨槽延迟授予新窗口。
-- KEYS为Fanout根HASH与roots/watch ZSET；ARGV前十七项为共同创建合同。
-- ARGV十八至二十项为完整创建摘要、原普通根截止及原准备摘要，均由同一私有请求派生。
-- 返回OK或ADOPTED及当前时刻/原截止，所有可预测拒绝先于首写；意外运行失败仍可能留下部分发布。
local maximum = 9007199254740991
local rootType = redis.call('TYPE', KEYS[1]).ok
local watchType = redis.call('TYPE', KEYS[2]).ok
-- 先检查全部写入坐标，不能发布CREATING后才发现watch不可写。
if (rootType ~= 'none' and rootType ~= 'hash') or (watchType ~= 'none' and watchType ~= 'zset') then
    return {'STORAGE_MISMATCH'}
end
local time = redis.call('TIME')
local seconds, micros = tonumber(time[1]), tonumber(time[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local deadline = tonumber(ARGV[19])
if now <= 0 or now > maximum or not deadline or deadline <= 0 or deadline > maximum then
    return {'CLOCK_MISMATCH'}
end
if deadline - now > tonumber(ARGV[14]) then
    return {'CLOCK_MISMATCH'}
end
-- 桶时刻再次限制旧截止，证明与写入之间的网络等待不能成为延长普通根责任的依据。
if deadline <= now then
    return {'DEADLINE_EXPIRED'}
end
local failure

-- field 业务作用：以原冻结字段长度为上界读取已有根，避免损坏HASH扩张创建采用工作。
-- 参数说明：
-- - name：固定合同或控制字段名。
-- - limit：该字段允许读取的字节上限。
-- 返回：原文本或缺席nil；超限记录LIMIT，调用方不得继续写入。
local function field(name, limit)
    if redis.call('HSTRLEN', KEYS[1], name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', KEYS[1], name) or nil
end

-- number 业务作用：复验已有创建进度的共同非负精确整数，拒绝歧义或残缺控制事实。
-- 参数说明：
-- - name：固定数字控制字段，必须存在。
-- 返回：规范非负整数；非法或缺席记录STORAGE_MISMATCH，不按零补证据。
local function number(name)
    local text = field(name, 16)
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local fields = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
local rawWatch = redis.call('ZSCORE', KEYS[2], ARGV[1])
local watch = tonumber(rawWatch)
if rawWatch and (not watch or watch <= 0 or watch > maximum or watch ~= math.floor(watch)) then
    return {'STORAGE_MISMATCH'}
end
if rootType == 'hash' then
    local state = field('state', 32)
    local digest = field('beginIntentDigest', 64)
    local prepared = field('rootPrepareIntentDigest', 64)
    if failure then
        return {failure}
    end
    -- 缺失旧证据不等于完整相同意图，不能借同snapshotId补写摘要或改目标合同。
    if not digest or not prepared then
        return {'INTENT_MISMATCH'}
    end
    if digest ~= ARGV[18] or prepared ~= ARGV[20] then
        return {'CONFLICT'}
    end
    if state ~= 'CREATING' then
        return {'STATE_MISMATCH'}
    end
    for index, name in ipairs(fields) do
        local value = field(name, string.len(ARGV[index]))
        if failure then
            return {failure}
        end
        if value ~= ARGV[index] then
            return {'CONFLICT'}
        end
    end
    local created = number('createdAt')
    local storedDeadline = number('createDeadlineAt')
    local nextWatch = number('nextWatchAt')
    local count = number('createdShardCount')
    local cursor = number('deliveryCursor')
    local success = number('successCount')
    local failed = number('failedCount')
    local dead = number('deadCount')
    local skipped = number('skippedCount')
    local cancelled = number('cancelledCount')
    if failure then
        return {failure}
    end
    -- 采用只确认完整既有发布，不重置合法分片进度，也不补偿丢失、错位的watch或计数。
    if created <= 0 or created > now or storedDeadline ~= deadline or nextWatch ~= deadline
            or not watch or watch ~= deadline or count > tonumber(ARGV[10]) or cursor > tonumber(ARGV[10])
            or success ~= 0 or failed ~= 0 or dead ~= 0 or skipped ~= 0 or cancelled ~= 0 then
        return {'STORAGE_MISMATCH'}
    end
    local ttl = redis.call('PTTL', KEYS[1])
    if ttl ~= -1 and ttl <= deadline - now then
        return {'RETENTION_LIMIT'}
    end
    return {'ADOPTED', string.format('%.0f', now), string.format('%.0f', deadline)}
end
-- 根已缺席但watch仍有身份时保留部分发布证据，不能把它当作允许重建的新批次。
if rawWatch then
    return {'STORAGE_MISMATCH'}
end
local nowText, deadlineText = string.format('%.0f', now), string.format('%.0f', deadline)
-- 完整合同及原截止先保存到根，再发布watch；后续意外异常仍由Unknown承担，不自动回滚或重放。
redis.call('HSET', KEYS[1],
    'fanoutId', ARGV[1], 'rootRunId', ARGV[2], 'rootAttempt', ARGV[3],
    'snapshotId', ARGV[4], 'snapshotPayload', ARGV[5], 'workerName', ARGV[6],
    'contractRevision', ARGV[7], 'schemaId', ARGV[8], 'wireCodec', ARGV[9], 'shardTotal', ARGV[10],
    'fanoutReceiptTimeoutMs', ARGV[11], 'fanoutReceiptMaxRetries', ARGV[12], 'failurePolicy', ARGV[13],
    'createTimeoutMs', ARGV[14], 'rootJobName', ARGV[15], 'rootScheduleShard', ARGV[16],
    'schedulerQualifier', ARGV[17], 'beginIntentDigest', ARGV[18], 'rootPrepareIntentDigest', ARGV[20],
    'state', 'CREATING', 'createdAt', nowText, 'createDeadlineAt', deadlineText, 'nextWatchAt', deadlineText,
    'createdShardCount', '0', 'deliveryCursor', '0', 'successCount', '0', 'failedCount', '0',
    'deadCount', '0', 'skippedCount', '0', 'cancelledCount', '0')
redis.call('ZADD', KEYS[2], deadlineText, ARGV[1])
return {'OK', nowText, deadlineText}
