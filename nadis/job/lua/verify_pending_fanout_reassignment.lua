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

local reassignedTerminalCounters = {SUCCEEDED = 1, FAILED = 2, DEAD = 3, SKIPPED = 4, CANCELLED = 5}

-- reassignedHandoff 业务作用：核对改派代次或已撤销目标的持久状态，使同批兄弟独立推进并按物理结果计数。
-- 参数说明：
-- - key：本桶已经核对原物理身份和负载预算的分片 HASH。
-- - policy：从原根冻结合同核对的失败策略。
-- - epoch：当前持久代次；原分配已撤销进入能力等待时允许零。
-- - fence：原根保留的最近一次物理执行权威。
-- - now：本次操作的 Redis 毫秒时刻。
-- - initialAt：原首投持久账中的消息时刻。
-- - receiptTimeout：本批原接收等待窗口。
-- - receiptLimit：该根允许同一分配继续发送通知的次数。
-- - receiptScore：本片当前接收索引分数或缺席。
-- - readyScore：本片当前待领取索引分数或缺席。
-- - leaseScore：本片当前租约索引分数或缺席。
-- - receiveDelay：曾接收的代次须提供原接收至 Ready 的间隔，已撤销原收件的等待形态使用 nil。
-- - leaseDuration：观察正在执行的代次时需提供原租约窗口；其它状态传 nil。
-- - observedState：观察或领取时提供的持久状态，用于区分能力等待、Ready、同代次业务重试与终态。
-- 返回：当前改派控制字段与其索引完整时为 true，仅读取有限控制字段，不确认消息或刷新租约。
local function reassignedHandoff(key, policy, epoch, fence, now, initialAt, receiptTimeout, receiptLimit, receiptScore, readyScore, leaseScore,
        receiveDelay, leaseDuration, observedState)
    local assignments = reassignmentInteger(field(key, 'assignmentCount', 16))
    local attempt = reassignmentInteger(field(key, 'attempt', 16))
    local node = field(key, 'targetNodeIdentity', 257)
    local startup = field(key, 'targetStartupId', 128)
    local heartbeat = reassignmentInteger(field(key, 'targetHeartbeatRevision', 16))
    local wakeups = reassignmentInteger(field(key, 'readyWakeupCount', 16))
    local retries = reassignmentInteger(field(key, 'receiptRetryCount', 16))
    local awaitingCapability = observedState == 'AWAITING_CAPABILITY'
    if not epoch or epoch < 0 or (epoch == 0 and not awaitingCapability) or not assignments or assignments < 1 or assignments > 2147483647
            or assignments - 1 > epoch or not attempt or attempt > 2147483647 or not heartbeat or heartbeat < 1
            or not node or not string.match(node, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') or not string.find(node, ':', 1, true)
            or not startup or not string.match(startup, '^[A-Za-z0-9][A-Za-z0-9._:-]*$')
            or not receiptLimit or receiptLimit > 2147483647 or not retries or retries > receiptLimit
            or not wakeups or wakeups > 2147483647
            or (wakeups > 0 and not awaitingCapability and (not observedState or receiveDelay == nil)) then
        return false
    end
    local reason = field(key, 'errorType', 19)
    local awaitingLease = awaitingCapability and reason == 'LEASE_EXPIRED'
    if awaitingLease and (epoch == 0 or not receiveDelay) then
        return false
    end
    local skipped = observedState == 'SKIPPED'
    local skipReason = skipped and field(key, 'resultSummary', 20) or nil
    local receiptSkipped = skipReason == 'RECEIPT_TIMEOUT'
    local capacitySkipped = skipReason == 'CAPACITY_TARGET_LOST'
    local startupSkipped = skipReason == 'START_TIMEOUT' or capacitySkipped
    if skipped then
        if policy ~= 'BEST_EFFORT' or (not receiptSkipped and (not startupSkipped or not receiveDelay)) then
            return false
        end
        if receiptSkipped then
            -- 接收前跳过只保留本代次投递和耗尽时刻，不能从旧执行记录拼成当前 Ready。
            receiveDelay = nil
        end
    end
    local receiver = node .. ':' .. startup
    local terminalState = not skipped and reassignedTerminalCounters[observedState] and observedState or nil
    local capacityText = field(key, 'capacityDeferredAt', 16)
    local capacityAt = reassignmentInteger(capacityText)
    if (capacitySkipped and (not capacityAt or wakeups == 0))
            or (capacityText and (not capacityAt or capacityAt == 0 or capacityAt > now
                or (observedState ~= 'RECEIVED' and not capacitySkipped))) then
        return false
    end
    local retryToken
    if observedState == 'RECEIVED' or startupSkipped or awaitingLease then
        local text = field(key, 'attemptToken', 16)
        if text and text ~= '' then
            retryToken = reassignmentInteger(text)
            if not retryToken or retryToken <= 0 or fence ~= retryToken then
                return false
            end
        end
    end
    if not leaseDuration and not terminalState then
        -- 同代次重试保留已退出的 token；首次交接只保留根 fence。两种等待都没有可用 owner 和租约。
        if leaseScore or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                or (not retryToken and field(key, 'attemptToken', 0) ~= '') then
            return false
        end
    end
    local id, deadlineText = field(key, 'inboxMessageId', 41), field(key, 'receiptDeadlineAt', 16)
    local deadline = reassignmentInteger(deadlineText)
    -- 能力等待已退出旧通知，历史计数仅说明曾经调度，不能让旧收件、可见或租约责任重新出现。
    if awaitingCapability and not awaitingLease and (receiveDelay or id ~= '' or deadlineText ~= '' or receiptScore) then
        return false
    end
    -- 本代次首次通知不早于原首投，每次重发都要消耗完整接收窗口。当前截止不足以容纳计数时拒绝接续。
    if id ~= '' and (not streamId(id) or not deadline or deadline - initialAt < receiptTimeout * (retries + 1)
            or deadline - now > receiptTimeout) then
        return false
    end
    local receivedAt, visible
    if receiveDelay == nil then
        if leaseDuration or terminalState or retryToken or readyScore
                or field(key, 'receivedByExecutorId', 0) ~= '' or field(key, 'receivedAt', 0) ~= ''
                or field(key, 'startVisibleAt', 0) ~= '' then
            return false
        end
        if id == '' then
            if deadlineText ~= '' or receiptScore or (retries ~= 0 and not awaitingCapability) then
                return false
            end
        elseif receiptSkipped and receiptScore or not receiptSkipped and tonumber(receiptScore) ~= deadline then
            return false
        end
    else
        receivedAt = reassignmentInteger(field(key, 'receivedAt', 16))
        visible = reassignmentInteger(field(key, 'startVisibleAt', 16))
        -- 本代次的可见点必须源于当前目标接收；运行或结束后不能再留有 Ready 唤醒。
        if receiptScore or id == '' or not deadline
                or not receivedAt or receivedAt < deadline - receiptTimeout or receivedAt > now
                or receivedAt > maximum - receiveDelay or not visible or visible < receivedAt
                or ((leaseDuration or terminalState or startupSkipped or awaitingLease) and readyScore)
                or (not leaseDuration and not terminalState and not startupSkipped and not awaitingLease and tonumber(readyScore) ~= visible)
                or field(key, 'receivedByExecutorId', #receiver) ~= receiver then
            return false
        end
        local initialVisible = receivedAt + receiveDelay
        if capacityAt then
            -- 容量起点由原接收承担，改写后的可见点仍须在该段等待之后，不能借独立字段伪造排队历史。
            if capacityAt < receivedAt or visible < capacityAt or (capacitySkipped and visible == capacityAt) then
                return false
            end
        elseif not leaseDuration and not terminalState and not awaitingLease then
            -- 普通唤醒只能推进原可见时刻，已取得过真实执行权的记录沿其执行时序接续。
            if visible < initialVisible or (wakeups > 0 and visible <= initialVisible)
                    or (not retryToken and (wakeups == 0 and visible ~= initialVisible or wakeups > 0 and visible - now > receiveDelay)) then
                return false
            end
        end
    end
    local history = field(key, 'startedAt', 16)
    local startedAt = reassignmentInteger(history)
    if awaitingCapability and not awaitingLease and reason ~= 'NO_CAPABLE_EXECUTOR' then
        return false
    end
    local summary = redis.call('HEXISTS', key, 'resultSummary') == 1
    if summary and redis.call('HSTRLEN', key, 'resultSummary') > 16777216 then
        return false
    end
    local result = field(key, 'resultCode', terminalState and 14 or (skipped and 7 or 5))
    local terminalFields = 0
    if leaseDuration then
        local token = reassignmentInteger(field(key, 'attemptToken', 16))
        local untilAt = reassignmentInteger(field(key, 'leaseUntil', 16))
        -- 当前 owner、根 fence 和租约索引共同证明这是另一片真实在途责任；兄弟完成不能代表它结算。
        if attempt == 0 or not token or token <= 0 or fence ~= token or not startedAt or startedAt < visible or startedAt > now
                or startedAt > maximum - leaseDuration or not untilAt or untilAt < startedAt + leaseDuration
                or untilAt - now > leaseDuration or tonumber(leaseScore) ~= untilAt or field(key, 'owner', #receiver) ~= receiver then
            return false
        end
    elseif skipped then
        local finishedAt = reassignmentInteger(field(key, 'finishedAt', 16))
        local due = receiptSkipped and deadline or visible
        -- 当前耗尽截止、退权和结果必须一并成立；已结束的分配不能承接后续领取。
        if id == '' or not due or not finishedAt or finishedAt < due or finishedAt > now
                or result ~= 'SKIPPED' or not summary or (reason and (attempt == 0 or reason ~= 'LEASE_EXPIRED'))
                or (receiptSkipped and (retries ~= receiptLimit or wakeups ~= 0)) then
            return false
        end
        local previousBefore = receiptSkipped and deadline - receiptTimeout * (retries + 1) or receivedAt
        if retryToken then
            -- 本代次执行后退回 Ready，当前接收之后的开始时刻和同一 fence 须保留。
            if attempt == 0 or not startedAt or startedAt < receivedAt or startedAt >= visible
                    or (capacityAt and capacityAt < startedAt) then
                return false
            end
        elseif (attempt == 0 and (history or fence))
                or (attempt > 0 and (not fence or not startedAt or startedAt < initialAt or startedAt > previousBefore)) then
            -- 没有本代次执行凭证时，只可带前一次分配已经退出的旧尝试。
            return false
        end
        terminalFields = 3
    elseif terminalState then
        local token = reassignmentInteger(field(key, 'attemptToken', 16))
        local finishedAt = reassignmentInteger(field(key, 'finishedAt', 16))
        local cancellation = field(key, 'cancelRequestedAt', 16)
        local cancelledAt = reassignmentInteger(cancellation)
        local expired = terminalState == 'DEAD' and result == 'LEASE_EXPIRED' and reason == 'LEASE_EXPIRED'
        local recoveredCancel = terminalState == 'CANCELLED' and reason == 'ROOT_CANCELLING'
        -- 只按真实退出执行权的记录计数；保留当前 fence 可区分本代次终态与旧执行或半发布。
        if attempt == 0 or not token or token <= 0 or fence ~= token or not startedAt or startedAt < visible
                or not finishedAt or finishedAt < startedAt or finishedAt > now
                or leaseScore or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                or (cancellation and (not cancelledAt or cancelledAt < startedAt or cancelledAt > finishedAt))
                or (not summary and not expired and not recoveredCancel)
                or (reason and not expired and not recoveredCancel)
                or (terminalState == 'SUCCEEDED' and result ~= 'SUCCESS')
                or (terminalState == 'FAILED' and result ~= 'FAIL_PERMANENT' and result ~= 'TIMEOUT')
                or (terminalState == 'DEAD' and result ~= 'RETRY' and not expired)
                or (terminalState == 'CANCELLED' and result ~= 'CANCELLED') then
            return false
        end
        terminalFields = 2 + (summary and 1 or 0) + (cancellation and 1 or 0)
    elseif awaitingLease then
        -- 租约到期的能力等待保留同代次旧接收和执行凭证；只有当前 Ready、收件与租约全部退出才供兄弟推进。
        if attempt == 0 or not retryToken or not startedAt or startedAt < visible or startedAt > now then
            return false
        end
    elseif retryToken then
        local expired = reason == 'LEASE_EXPIRED'
        local bareExpiry = expired and not summary and not result
        -- 退避必须晚于本代次真实执行。原生撤权可以没有业务结果，保留的 RETRY 摘要只能来自更早的完整尝试。
        if attempt == 0 or not startedAt or startedAt < receivedAt or startedAt > now or startedAt >= visible
                or (capacityAt and capacityAt < startedAt)
                or (reason and not expired)
                or (not bareExpiry and (result ~= 'RETRY' or not summary or (expired and attempt <= 1))) then
            return false
        end
    elseif (attempt == 0 and (history ~= nil or fence))
            or (attempt > 0 and (not fence or not startedAt or startedAt < initialAt or startedAt > (receivedAt or now))) then
        return false
    end
    if not terminalState and not skipped then
        if reason and (leaseDuration or (reason ~= 'LEASE_EXPIRED' and reason ~= 'NO_CAPABLE_EXECUTOR')) then
            return false
        end
        if (summary and (attempt == 0 or result ~= 'RETRY')) or (not summary and result ~= nil) then
            return false
        end
    end
    local routeTotal = field(key, 'capacityRouteTotal', 16)
    local routeCount = field(key, 'capacityRouteCount', 16)
    local routeBlocked = field(key, 'capacityRouteBlockedAt', 16)
    local totalRoutes = reassignmentInteger(routeTotal)
    local currentRoutes = reassignmentInteger(routeCount)
    local blockedAt = reassignmentInteger(routeBlocked)
    local escaped = field(key, 'capacityTargetLostEscapeUsed', 1)
    -- 尽力策略的正代次只能逐次来自容量换节点，普通失联不会增加代次、消耗故障配额或进入能力等待。
    if policy ~= 'REASSIGN_ON_FAILURE' and (policy ~= 'BEST_EFFORT' or awaitingCapability
            or assignments ~= 1 or totalRoutes ~= epoch or escaped) then
        return false
    end
    -- 路由累计不得超出实际代次。短期计数和封锁时刻只随尚未执行的分配保留，不能充当当前租约或终态证据。
    if (routeTotal and (not totalRoutes or totalRoutes < 1 or totalRoutes > epoch))
            or (routeCount and (leaseDuration or terminalState or awaitingCapability or not currentRoutes or currentRoutes < 1
                or not totalRoutes or currentRoutes > totalRoutes))
            or (routeBlocked and (not currentRoutes or not blockedAt
                or blockedAt < math.max(initialAt, startedAt or initialAt) or blockedAt > now))
            or (escaped and (escaped ~= '1' or epoch == 0)) then
        return false
    end
    local plan = field(key, 'shardPlanDigest', 64)
    local batch = field(key, 'shardBatchDigest', 64)
    if (plan ~= nil) ~= (batch ~= nil) or (plan and (#plan ~= 64 or #batch ~= 64 or string.find(plan .. batch, '[^0-9a-f]'))) then
        return false
    end
    local fields = 32 + (plan and 2 or 0) + (history and 1 or 0) + (reason and 1 or 0)
        + terminalFields + (not terminalState and not skipped and summary and 2 or 0)
        + (capacityAt and 1 or 0) + (routeTotal and 1 or 0) + (escaped and 1 or 0)
        + (routeCount and 1 or 0) + (routeBlocked and 1 or 0)
    return not failure and redis.call('HLEN', key) == fields
end
