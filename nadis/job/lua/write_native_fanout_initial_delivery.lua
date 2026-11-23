-- 业务作用：普通槽仍在原等待期间，仅发布同桶已核对的原生首投范围。
-- KEYS：共同观察键之后按本批顺序追加目标通知通道。
-- ARGV：共同观察载荷后追加等待直证、原提交坐标和全部冻结目标材料。
-- 返回：一次成功的时刻、期限、连续游标和实际消息 ID，或首写前的确定拒绝。
do
    local proofAt, budget, waitUntil = integer(ARGV[baseArgs + 1]), integer(ARGV[baseArgs + 2]), integer(ARGV[baseArgs + 3])
    local margin, previous = integer(ARGV[baseArgs + 4]), integer(ARGV[baseArgs + 5])
    local publish, origin = ARGV[baseArgs + 8], ARGV[baseArgs + 9]
    local timeout = integer(ARGV[20])
    if not proofAt or not budget or budget <= 0 or budget > 30000 or not waitUntil or not margin or margin < drift
            or not previous or not timeout or timeout <= 0 or timeout > maximum - now
            or ARGV[baseArgs + 6] ~= committedText or ARGV[baseArgs + 7] ~= event
            or (publish ~= 'PUBLISH' and publish ~= 'SPUBLISH') then
        return {'RECORD'}
    end
    -- 普通槽直证有独立截止，时钟跨度或预算不足时保留原等待退出责任。
    if now < previous or now - proofAt < -drift or now - proofAt > budget + drift or now >= waitUntil - margin then
        return {'STALE'}
    end
    local expiry = now + timeout
    local horizon = math.max(waitUntil, expiry) - now
    for i = 1, 4 do
        local ttl = redis.call('PTTL', KEYS[i])
        if (i ~= 4 or receiptType ~= 'none') and ttl ~= -1 and ttl <= horizon then
            return {'RECORD'}
        end
    end
    for seq = 0, total - 1 do
        local expected = baseArgs + 10 + 4 * seq
        local row = rows[seq + 1]
        local runID = ARGV[expected + 3]
        -- 全部原目标与核过摘要的冻结成员相符才可下发，避免把当前篡改的分片目标发到原 inbox。
        if row[2] ~= ARGV[expected] or row[3] ~= ARGV[expected + 1] or row[4] ~= ARGV[expected + 2]
                or row[6] ~= origin or #runID ~= 32 or not string.match(runID, '^[0-9a-f]+$')
                or (seq < cursor and row[7] ~= runID) then
            return {'RECORD'}
        end
        if seq >= cursor then
            local ttl = redis.call('PTTL', KEYS[5 + 2 * seq])
            if ttl ~= -1 and ttl <= horizon then
                return {'RECORD'}
            end
        end
    end

    local ids = {}
    local nowText, expiryText = string.format('%.0f', now), string.format('%.0f', expiry)
    -- 先持久登记未决游标。中途退出会保留责任，后续读取不能把残缺批次当成新工作重放。
    redis.call('HSET', root, 'nativeDeliveryPendingCursor', ARGV[12])
    for seq = cursor, endCursor - 1 do
        local coordinate = tostring(seq)
        local shard, inbox = KEYS[5 + 2 * seq], KEYS[6 + 2 * seq]
        local message = redis.call('XADD', inbox, '*', 'fanoutId', ARGV[1], 'seq', coordinate,
            'assignmentEpoch', '0', 'shardRunId', ARGV[baseArgs + 13 + 4 * seq], 'schedulerQualifier', ARGV[6])
        ids[#ids + 1] = message
        redis.call('HSET', shard, 'inboxMessageId', message, 'receiptDeadlineAt', expiryText)
        redis.call('ZADD', receipts, expiryText, ARGV[1] .. ':' .. coordinate)
    end
    -- 只有本批各 Stream 与 receipt 全部成立才对读者开放新游标，通知始终在持久责任之后。
    redis.call('HSET', root, 'deliveryCursor', tostring(endCursor))
    redis.call('HDEL', root, 'nativeDeliveryPendingCursor')
    for index, message in ipairs(ids) do
        redis.call(publish, KEYS[baseKeys + index], ARGV[1] .. '|' .. tostring(cursor + index - 1) .. '|0|' .. message)
    end
    return {'OK', nowText, expiryText, tostring(endCursor), ids}
end
