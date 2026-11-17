-- 业务作用：在原创建意图的全部桶坐标缺席时持久建立取消屏障，关闭迟到Begin及分片发布，保留普通根和未知责任。
-- KEYS为root/watch/GC/receipts/ready/leases及全部原序Shard，ARGV为原二十项创建参数、原因、屏障摘要和原根证明时刻/预算/漂移/协议。
-- 返回完整OK或ADOPTED及固定保护时刻；部分发布不补写，不生成物理终态、完成事件、GC或普通根结果。
local maximum = 9007199254740991
local total = tonumber(ARGV[10])
if #ARGV ~= 26 or not total or total < 1 or total > 1024 or total ~= math.floor(total)
        or #KEYS ~= 6 + total or string.len(ARGV[5]) > 4194304
        or string.len(ARGV[21]) < 1 or string.len(ARGV[21]) > 4096
        or string.len(ARGV[22]) ~= 64 or not string.match(ARGV[22], '^[0-9a-f]+$') then
    return {'LIMIT'}
end
local rootType = redis.call('TYPE', KEYS[1]).ok
if rootType ~= 'none' and rootType ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
-- 共享索引中其它批次仍有责任，必须保留索引本体且只检查本批次的精确成员。
for index = 2, 6 do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local proofNow, window, drift = tonumber(ARGV[23]), tonumber(ARGV[24]), tonumber(ARGV[25])
local deadline, duration, protocol = tonumber(ARGV[19]), tonumber(ARGV[14]), tonumber(ARGV[26])
if now <= 0 or now > maximum or not proofNow or proofNow <= 0 or proofNow > maximum
        or not window or window < 1 or window > 30000 or window ~= math.floor(window)
        or not drift or drift < 0 or drift > maximum or drift ~= math.floor(drift)
        or not deadline or deadline <= 0 or deadline > maximum
        or not duration or duration < 1 or not protocol or protocol < 1
        or (proofNow > now and proofNow - now > drift)
        or (now > proofNow and now - proofNow > window + drift)
        or (deadline > now and deadline - now > duration + drift) then
    return {'CLOCK_MISMATCH'}
end
-- 任何实际Shard或执行索引成员都可能属于未确认发布，不能以根缺席覆盖它们或推断业务已退出。
for index = 1, total do
    if redis.call('TYPE', KEYS[6 + index]).ok ~= 'none' then
        return {'STATE_MISMATCH'}
    end
    local member = ARGV[1] .. ':' .. string.format('%.0f', index - 1)
    for position = 4, 6 do
        if redis.call('ZSCORE', KEYS[position], member) then
            return {'STORAGE_MISMATCH'}
        end
    end
end
if redis.call('ZSCORE', KEYS[3], ARGV[1]) then
    return {'STATE_MISMATCH'}
end
local fields = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createTimeoutMs',
    'rootJobName', 'rootScheduleShard', 'schedulerQualifier'}
local expected = {
    protocolVersion = ARGV[26],
    beginIntentDigest = ARGV[18],
    rootPrepareIntentDigest = ARGV[20],
    state = 'CANCELLING',
    createDeadlineAt = ARGV[19],
    createdShardCount = '0',
    deliveryCursor = '0',
    successCount = '0',
    failedCount = '0',
    deadCount = '0',
    skippedCount = '0',
    cancelledCount = '0',
    cancelCursor = '0',
    cancelReason = ARGV[21],
    cancelIntentDigest = ARGV[22],
    absentCreationCancelIntentDigest = ARGV[22],
}
for index, name in ipairs(fields) do
    expected[name] = ARGV[index]
end
local used, failure = 0, nil

-- field 业务作用：以原合同及累计控制预算复验屏障，不读取异常放大的快照或其它字段。
-- 参数说明：
-- - name：固定合同、屏障或时刻字段。
-- - limit：本字段允许读取的字节上限。
-- 返回：原文本或缺席nil；超量保留LIMIT并禁止后续写入。
local function field(name, limit)
    local size = redis.call('HSTRLEN', KEYS[1], name)
    if size > limit or size > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + size
    return redis.call('HGET', KEYS[1], name) or nil
end

local watch = redis.call('ZSCORE', KEYS[2], ARGV[1])
if rootType == 'hash' then
    if redis.call('PTTL', KEYS[1]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
    local count = 0
    for name, value in pairs(expected) do
        count = count + 1
        local actual = field(name, string.len(value))
        if failure then
            return {failure}
        end
        -- 已有根只允许同一完整屏障采用，普通创建根、另一原因或半发布不能由本动作接管。
        if actual ~= value then
            return {'INTENT_MISMATCH'}
        end
    end
    local protectedText = field('cancelProtectedAt', 16)
    local completed = field('absentCreationCancelCompletedDigest', 64)
    local created = field('createdAt', 16)
    local nextWatch = field('nextWatchAt', 16)
    local completedAt = field('absentCreationCancelCompletedAt', 16)
    if failure then
        return {failure}
    end
    local protected = protectedText and tonumber(protectedText)
    if not protected or protected <= 0 or protected > maximum or protected > now
            or not string.match(protectedText, '^[1-9][0-9]*$') then
        return {'CLOCK_MISMATCH'}
    end
    if completed ~= ARGV[22] or created ~= protectedText or nextWatch ~= protectedText
            or completedAt ~= protectedText or tonumber(watch) ~= protected
            or redis.call('HLEN', KEYS[1]) ~= count + 5 then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', 'CANCELLING', ARGV[10], protectedText, protectedText, string.format('%.0f', now)}
end
-- 孤立watch可能来自未完成创建或取消，不得借当前缺席补齐历史。
if watch then
    return {'STORAGE_MISMATCH'}
end
local nowText = string.format('%.0f', now)
expected.createdAt = nowText
expected.cancelProtectedAt = nowText
expected.nextWatchAt = nowText
local values = {}
for name, value in pairs(expected) do
    values[#values + 1] = name
    values[#values + 1] = value
end
-- 第一条持久写入即关闭原创建意图；watch或完整标记随后失败仍保留保护，不自动补写或重新开放。
redis.call('HSET', KEYS[1], unpack(values))
redis.call('ZADD', KEYS[2], nowText, ARGV[1])
-- 完整确认最后发布，避免仅根或仅watch被当作已完成屏障，未知责任仍独立保留。
redis.call('HSET', KEYS[1], 'absentCreationCancelCompletedDigest', ARGV[22], 'absentCreationCancelCompletedAt', nowText)
return {'OK', 'CANCELLING', ARGV[10], nowText, nowText, nowText}
