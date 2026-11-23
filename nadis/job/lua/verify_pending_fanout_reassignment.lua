-- reassignmentInteger 业务作用：将已改派分片的控制数字限制在两端共同的持久精确整数域。
-- 参数说明：
-- - text：从原分片读取的有界十进制字段。
-- 返回：有效非负整数；缺席、超限和非规范文本返回 nil。
local function reassignmentInteger(text)
    if type(text) ~= 'string' or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

-- pendingReassignment 业务作用：将已改派但尚未接收的兄弟计为未完成，使新代次交接不阻塞同批其它分片。
-- 参数说明：
-- - key：本桶已经核对原物理身份和负载预算的分片 HASH。
-- - epoch：由分片当前字段读出的正代次。
-- - fence：原根保留的最近一次物理执行权威。
-- - now：本次操作的 Redis 毫秒时刻。
-- - initialAt：原首投持久账中的消息时刻。
-- - receiptTimeout：本批原接收等待窗口。
-- - receiptScore：本片当前接收索引分数或缺席。
-- - readyScore：本片当前待领取索引分数或缺席。
-- - leaseScore：本片当前租约索引分数或缺席。
-- 返回：原改派交接字段完整且未持新执行权时为 true，仅读取有限控制字段，不确认任何消息。
local function pendingReassignment(key, epoch, fence, now, initialAt, receiptTimeout, receiptScore, readyScore, leaseScore)
    local assignments = reassignmentInteger(field(key, 'assignmentCount', 16))
    local attempt = reassignmentInteger(field(key, 'attempt', 16))
    local node = field(key, 'targetNodeIdentity', 257)
    local startup = field(key, 'targetStartupId', 128)
    local heartbeat = reassignmentInteger(field(key, 'targetHeartbeatRevision', 16))
    if not epoch or epoch < 1 or not assignments or assignments < 1 or assignments > 2147483647
            or assignments - 1 > epoch or not attempt or attempt > 2147483647 or not heartbeat or heartbeat < 1
            or not node or not string.match(node, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') or not string.find(node, ':', 1, true)
            or not startup or not string.match(startup, '^[A-Za-z0-9][A-Za-z0-9._:-]*$')
            or field(key, 'receiptRetryCount', 1) ~= '0' or field(key, 'readyWakeupCount', 1) ~= '0'
            or readyScore or leaseScore then
        return false
    end
    -- 新代次的接收人和旧执行权都必须已经退出；旧根 fence 仅作历史观察。
    for _, name in ipairs({'owner', 'attemptToken', 'leaseUntil', 'receivedByExecutorId', 'receivedAt', 'startVisibleAt'}) do
        if field(key, name, 0) ~= '' then
            return false
        end
    end
    local id, deadlineText = field(key, 'inboxMessageId', 41), field(key, 'receiptDeadlineAt', 16)
    if id == '' then
        if deadlineText ~= '' or receiptScore then
            return false
        end
    else
        local deadline = reassignmentInteger(deadlineText)
        if not streamId(id) or not deadline or deadline <= initialAt or deadline - now > receiptTimeout
                or tonumber(receiptScore) ~= deadline then
            return false
        end
    end
    local history = field(key, 'startedAt', 16)
    local startedAt = reassignmentInteger(history)
    if (attempt == 0 and (history ~= nil or fence)) or (attempt > 0 and (not fence or not startedAt or startedAt < initialAt or startedAt > now)) then
        return false
    end
    local reason = field(key, 'errorType', 19)
    if reason and reason ~= 'LEASE_EXPIRED' and reason ~= 'NO_CAPABLE_EXECUTOR' then
        return false
    end
    local result = field(key, 'resultCode', 5)
    local summary = redis.call('HEXISTS', key, 'resultSummary') == 1
    if (summary and (attempt == 0 or result ~= 'RETRY' or redis.call('HSTRLEN', key, 'resultSummary') > 16777216))
            or (not summary and result ~= nil) then
        return false
    end
    local routeTotal = field(key, 'capacityRouteTotal', 16)
    local escaped = field(key, 'capacityTargetLostEscapeUsed', 1)
    if (routeTotal and ((reassignmentInteger(routeTotal) or 0) < 1)) or (escaped and escaped ~= '1') then
        return false
    end
    local plan = field(key, 'shardPlanDigest', 64)
    local batch = field(key, 'shardBatchDigest', 64)
    if (plan ~= nil) ~= (batch ~= nil) or (plan and (#plan ~= 64 or #batch ~= 64 or string.find(plan .. batch, '[^0-9a-f]'))) then
        return false
    end
    local fields = 32 + (plan and 2 or 0) + (history and 1 or 0) + (reason and 1 or 0) + (summary and 2 or 0)
        + (routeTotal and 1 or 0) + (escaped and 1 or 0)
    return not failure and redis.call('HLEN', key) == fields
end
