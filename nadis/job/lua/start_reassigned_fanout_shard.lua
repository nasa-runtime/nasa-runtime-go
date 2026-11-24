-- 业务作用：在当前改派接收和原 fence 复验成立后领取同一物理分片，或只读采用原 owner 的已有租约。
-- 沿用共同领取脚本的同桶键和参数；返回完整 STARTED 或 ADOPTED 事实。
do
    local epoch = reassignmentInteger(ARGV[5])
    local running = p.SeenState == 'RUNNING'
    local retiredToken = integer(p.RetiredToken, false)
    local restarting = not running and retiredToken ~= nil
    local lease = integer(p.StartLease, false)
    local attempt = integer(p.Shard.attempt, true)
    local limit = integer(p.StartMaxAttempts, false)
    local retryDelay = integer(p.StartRetryDelay, false)
    local summaryLimit = integer(p.StartSummaryLimit, false)
    local previousFence = integer(p.PreviousFence, true)
    local wakeups = integer(p.Shard.readyWakeupCount, true)
    local capacityText = field(shard, 'capacityDeferredAt', 16)
    if not epoch or epoch < 1 or p.Starting ~= true
            or (not running and p.SeenState ~= 'RECEIVED') or not lease or not attempt or not limit or not summaryLimit or not retryDelay
            or not wakeups
            or (capacityText or '') ~= (p.CapacityDeferredAt or '')
            or not previousFence or (fences[seq] or 0) ~= previousFence or not p.StartIntent or #p.StartIntent ~= 64
            or (p.RetiredToken and not retiredToken)
            or (retiredToken and (running and previousFence - 1 ~= retiredToken or not running and previousFence ~= retiredToken))
            or (not running and (p.Shard.attemptToken or '') ~= (p.RetiredToken or ''))
            or string.find(p.StartIntent, '[^0-9a-f]') or redis.call('HSTRLEN', shard, 'resultSummary') > summaryLimit
            or redis.call('HEXISTS', shard, 'fanoutRedeliveryPending') == 1
            or redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 1
            or redis.call('HEXISTS', shard, 'cancelRequestedAt') == 1 then
        -- 旧 fence 一旦变化或原动作未收口，本次不能用早先读取的尝试信息授予执行权。
        return {failure or 'STORAGE_MISMATCH'}
    end
    local duration = running and lease or nil
    if not reassignedHandoff(shard, p.Root.failurePolicy, epoch, fences[seq], now, deliveredAt, timeout, maximumReceipts,
            receipt, readyScore, leaseScore, delay, duration, p.SeenState) then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local at = integer(p.ReceivedAt, false)
    local visible = integer(p.StartVisibleAt, false)
    if not at or not visible or p.ReceivedBy ~= ARGV[4] or field(shard, 'receivedByExecutorId', #ARGV[4]) ~= ARGV[4]
            or field(shard, 'receivedAt', 16) ~= p.ReceivedAt or field(shard, 'startVisibleAt', 16) ~= p.StartVisibleAt then
        return {failure or 'IDENTITY_MISMATCH'}
    end
    if restarting and not capacityText then
        local startedAt = integer(p.StartedAt, false)
        local completedAt = (priorVisible or visible) - retryDelay
        -- 唤醒可以延后退避可见点；仍要求足额的原退避，当前 Ready 未到期时不能取得新 token。
        if not startedAt or completedAt < startedAt or (wakeups == 0 and completedAt > now) then
            return {failure or 'STORAGE_MISMATCH'}
        end
    end
    if readyAdvanced then
        -- 当前代次仍有效但可见点已变动，保留新索引并让调用方重新观察。
        return {'STALE_READY', string.format('%.0f', now), p.StartVisibleAt}
    end
    if visible > now then
        return {'NOT_DUE'}
    end
    if p.Loading and not running then
        return {'NOT_RUNNING'}
    end
    local nowText = string.format('%.0f', now)
    local leaseUntil = running and integer(p.Shard.leaseUntil, false) or now + lease
    if running and leaseUntil <= now then
        -- 当前执行者失去租约后只能交由到期恢复，不确认消息或借采用续租。
        return {'LEASE_EXPIRED'}
    end
    if not running then
        if not messagePresent and not restarting then
            return {'STORAGE_MISMATCH'}
        end
        if attempt >= limit or attempt >= 2147483647 then
            return {'STATE_MISMATCH'}
        end
        if now > maximum - lease then
            return {'CLOCK_MISMATCH'}
        end
        if previousFence >= maximum then
            return {'FENCING_REGRESSION'}
        end
    end
    for _, key in ipairs({root, shard, receipts, ready, KEYS[6], KEYS[8], KEYS[9], KEYS[10]}) do
        local ttl = redis.call('PTTL', key)
        if ttl ~= -1 and ttl ~= -2 and ttl <= math.max(wait, leaseUntil) - now then
            return {'RETENTION_LIMIT'}
        end
    end
    local pending = redis.pcall('XPENDING', KEYS[6], 'redis-job-fanout', '0-0', '0-0', 1)
    local missing = type(pending) == 'table' and type(pending.err) == 'string'
        and (string.sub(pending.err, 1, 8) == 'NOGROUP ' or string.sub(pending.err, 1, 9) == '-NOGROUP ')
    if type(pending) ~= 'table' or (pending.err and not missing) or ((running or restarting) and missing) then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if failure then
        return {failure}
    end
    if running then
        return {'ADOPTED', p.Shard.attempt, p.Shard.attemptToken, nowText, p.Shard.leaseUntil, p.StartedAt}
    end

    -- 新目标的 inbox 可能首次被领取。确认实际消息后才建立自有组，旧目标的组不参与本次领取。
    if missing then
        redis.call('XGROUP', 'CREATE', KEYS[6], 'redis-job-fanout', '0-0')
    end
    local attemptText, tokenText = string.format('%.0f', attempt + 1), string.format('%.0f', previousFence + 1)
    local leaseText = string.format('%.0f', leaseUntil)
    -- 执行权成立后结束本轮容量等待和路由封锁，累计迁移量继续保留为原物理片历史。
    redis.call('HDEL', shard, 'capacityDeferredAt', 'capacityRouteCount', 'capacityRouteBlockedAt')
    -- 先推进原物理 fence，再发布新 owner 与租约；旧超时归因随新执行权成立而解除。
    redis.call('HSET', root, 'fence:' .. ARGV[2], tokenText)
    redis.call('HDEL', shard, 'errorType')
    redis.call('HSET', shard, 'state', 'RUNNING', 'attempt', attemptText, 'attemptToken', tokenText,
        'owner', ARGV[4], 'startedAt', nowText, 'leaseUntil', leaseText, 'readyWakeupCount', capacityText and '0' or p.Shard.readyWakeupCount)
    redis.call('ZADD', KEYS[10], leaseText, member)
    redis.call('ZREM', ready, member)
    if messagePresent then
        -- 原生领取可能已删正文，只有核实仍在的同一消息可以确认。
        redis.call('XACK', KEYS[6], 'redis-job-fanout', p.Shard.inboxMessageId)
    end
    return {'STARTED', attemptText, tokenText, nowText, leaseText, nowText}
end
