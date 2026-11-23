-- 业务作用：在共同根证明、原物理分片和真实收件消息成立后，确认当前改派代次的接收与 Ready。
-- 沿接收脚本的同槽键与参数；返回原标准接收、采用或拒绝回执。
do
    local epoch = reassignmentInteger(ARGV[5])
    local receiveDelay = p.SeenState == 'RECEIVED' and delay or nil
    if not epoch or epoch < 1 or p.Starting == true or p.Root.failurePolicy ~= 'REASSIGN_ON_FAILURE'
            or (p.SeenState ~= 'AWAITING_RECEIPT' and p.SeenState ~= 'RECEIVED') or not messagePresent
            or redis.call('HEXISTS', shard, 'fanoutRedeliveryPending') == 1
            or redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 1
            or redis.call('HEXISTS', shard, 'cancelRequestedAt') == 1
            or not reassignedHandoff(shard, epoch, fences[seq], now, deliveredAt, timeout, maximumReceipts,
                receipt, readyScore, leaseScore, receiveDelay) then
        -- 当前消息、旧 fence 与待接收证据必须同时成立，不采用部分写入或其它代次的控制材料。
        return {failure or 'STORAGE_MISMATCH'}
    end
    local at, visible = now, now + delay
    if receiveDelay then
        at, visible = integer(p.ReceivedAt, false), integer(p.StartVisibleAt, false)
        if not at or not visible or p.ReceivedBy ~= ARGV[4]
                or field(shard, 'receivedByExecutorId', #ARGV[4]) ~= ARGV[4]
                or field(shard, 'receivedAt', 16) ~= p.ReceivedAt or field(shard, 'startVisibleAt', 16) ~= p.StartVisibleAt then
            return {failure or 'IDENTITY_MISMATCH'}
        end
    end
    local remaining = math.max(wait, visible) - now
    for _, key in ipairs({root, shard, receipts, ready, KEYS[6], KEYS[8], KEYS[9], KEYS[10]}) do
        local ttl = redis.call('PTTL', key)
        if ttl ~= -1 and ttl ~= -2 and ttl <= remaining then
            return {'RETENTION_LIMIT'}
        end
    end
    if failure then
        return {failure}
    end
    local nowText, atText, visibleText = string.format('%.0f', now), string.format('%.0f', at), string.format('%.0f', visible)
    if receiveDelay then
        return {'ADOPTED', nowText, atText, visibleText}
    end
    -- 持久绑定当前接收人后才撤换同代次截止，Ready 建立后再通知。旧 attempt 和 fence 保留给后继领取。
    redis.call('HSET', shard, 'state', 'RECEIVED', 'receivedByExecutorId', ARGV[4], 'receivedAt', atText, 'startVisibleAt', visibleText)
    redis.call('ZREM', receipts, member)
    redis.call('ZADD', ready, visibleText, member)
    redis.call(ARGV[7], KEYS[5], ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[5] .. '|RECEIVED')
    return {'OK', nowText, atText, visibleText}
end
