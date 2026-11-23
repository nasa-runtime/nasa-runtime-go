-- skipFanoutShard 业务作用：按实际物理分片计数聚合当前已核对的 BEST_EFFORT 超时。
-- 参数说明：
-- - retention：Fanout 终态的保留毫秒数。
-- - completionMaxLen：完成流的近似长度界限。
-- - reason：已由对应耗尽阶段确认的超时原因。
-- - hasMessage：已验证需要撤销的原消息仍存在。
-- 返回：仅在当前分片计入后交付根进展。物理事实、计数或保留期限冲突时在首写前拒绝。
local function skipFanoutShard(retention, completionMaxLen, reason, hasMessage)
    if not retention or not completionMaxLen or KEYS[11 + seq] ~= shard then
        return {'LIMIT'}
    end
    local classes = {SUCCEEDED = 1, FAILED = 2, DEAD = 3, SKIPPED = 4, CANCELLED = 5}
    local names = {'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}
    local counts, terminal = {0, 0, 0, 0, 0}, 0
    for position = 0, total - 1 do
        local sibling, coordinate = KEYS[11 + position], tostring(position)
        if redis.call('TYPE', sibling).ok ~= 'hash'
                or field(sibling, 'fanoutId', 32) ~= ARGV[1]
                or field(sibling, 'rootRunId', 32) ~= ARGV[12]
                or field(sibling, 'snapshotId', #ARGV[16]) ~= ARGV[16]
                or field(sibling, 'schedulerQualifier', #ARGV[9]) ~= ARGV[9]
                or field(sibling, 'shardIndex', 16) ~= coordinate or field(sibling, 'seq', 16) ~= coordinate
                or field(sibling, 'shardTotal', 16) ~= ARGV[21]
                or redis.call('HEXISTS', sibling, 'fanoutLeaseRecoveryIntent') == 1 then
            return {failure or 'IDENTITY_MISMATCH'}
        end
        local siblingState = field(sibling, 'state', 32)
        local class = classes[siblingState or '']
        if class then
            local completed = integer(field(sibling, 'finishedAt', 16), false)
            local siblingMember = ARGV[1] .. ':' .. coordinate
            local lease = field(sibling, 'leaseUntil', 16) or ''
            local result = field(sibling, 'resultCode', 128)
            -- 已退出且确属于原根的物理终态才能计数，根计数或同名索引不能单独代替完成事实。
            if position >= cursor or not completed or completed < committed or completed > now
                    or (field(sibling, 'owner', 0) or '') ~= '' or (lease ~= '' and lease ~= '0')
                    or not result or result == ''
                    or redis.call('ZSCORE', receipts, siblingMember) or redis.call('ZSCORE', ready, siblingMember)
                    or redis.call('ZSCORE', leases, siblingMember) then
                return {failure or 'COUNT_MISMATCH'}
            end
            counts[class], terminal = counts[class] + 1, terminal + 1
        elseif siblingState ~= 'AWAITING_RECEIPT' and siblingState ~= 'RECEIVED' and siblingState ~= 'RUNNING' then
            return {failure or 'STORAGE_MISMATCH'}
        end
    end
    for class, name in ipairs(names) do
        if counts[class] ~= integer(field(root, name, 16), true) then
            return {failure or 'COUNT_MISMATCH'}
        end
    end
    if failure then
        return {failure}
    end
    if terminal >= total or redis.call('ZSCORE', gc, ARGV[1]) then
        return {'COUNT_MISMATCH'}
    end
    local final = terminal + 1 == total
    if final and now > maximum - retention then
        return {'CLOCK_MISMATCH'}
    end
    local expireAt = final and now + retention or 0
    local horizon = math.max(wait, expireAt) - now
    for index, key in ipairs(KEYS) do
        if index ~= 3 then
            local ttl = redis.call('PTTL', key)
            if ttl ~= -1 and ttl ~= -2 and ttl <= horizon then
                return {'RETENTION_LIMIT'}
            end
        end
    end
    if hasMessage then
        local refusal = retireFanoutInbox(inbox, ARGV[26])
        if refusal then
            return {refusal}
        end
    end
    -- 先收回旧收件和索引再发布终态，随后只计入一次；最后一片才登记根保留期限及完成事件。
    redis.call('ZREM', receipts, member)
    redis.call('ZREM', ready, member)
    redis.call('ZREM', leases, member)
    local nowText = string.format('%.0f', now)
    redis.call('HSET', shard, 'state', 'SKIPPED', 'finishedAt', nowText, 'resultCode', 'SKIPPED',
        'resultSummary', reason, 'owner', '', 'leaseUntil', '')
    redis.call('HINCRBY', root, 'skippedCount', 1)
    local rootResult, expireText = 'WAITING_CHILDREN', string.format('%.0f', expireAt)
    if final then
        rootResult = counts[2] + counts[3] > 0 and 'FAILED' or 'PARTIAL_FAILED'
        redis.call('HSET', root, 'state', rootResult, 'finishedAt', nowText, 'expireAt', expireText)
        redis.call('ZADD', gc, expireAt, ARGV[1])
        redis.call('XADD', completion, 'MAXLEN', '~', string.format('%.0f', completionMaxLen), '*', 'event', 'FANOUT_COMPLETED',
            'fanoutId', ARGV[1], 'rootRunId', ARGV[12], 'state', rootResult)
    end
    return {'OK', rootResult, tostring(terminal + 1), nowText, expireText}
end
