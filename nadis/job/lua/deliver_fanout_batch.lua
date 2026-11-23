-- 业务作用：复验原提交、完整参数与已知前批，先建立持久消息和回执，再发布连续投递账及通知。
-- KEYS保留root/receipts及本批shard/inbox/notify，随后为watch/completion和全部原序shard/inbox/notify，末两项为只读ready和leases。
-- ARGV保留共同四头和每片四参数，最后追加最多32MiB的冻结原计划与普通根当前证明。
-- 返回完整OK/ADOPTED、当前及原投递时刻、原receipt期限、连续cursor、消息ID和本批账，或单项固定拒绝。
local maximum = 9007199254740991
local count = tonumber(ARGV[1])
if not count or count < 1 or count > 1024 or count ~= math.floor(count)
        or #ARGV ~= 5 + count * 4 or string.len(ARGV[#ARGV]) > 33554432 then
    return {'LIMIT'}
end
local p = cjson.decode(ARGV[#ARGV])
local total, start, index = p.Total, p.Start, p.Index
if not total or total < 1 or total > 1024 or total ~= math.floor(total)
        or not start or start < 0 or start ~= math.floor(start)
        or not index or index < 0 or index ~= math.floor(index)
        or p.Count ~= count or start ~= index * p.AddBatchSize
        or count ~= math.min(p.AddBatchSize, total - start)
        or #p.Members ~= total or #p.ShardRunIDs ~= total or #p.Previous ~= index
        or #KEYS ~= 6 + count * 3 + total * 3
        or #p.AddMarkers ~= math.floor((total - 1) / p.AddBatchSize) + 1
        or (ARGV[3] ~= 'PUBLISH' and ARGV[3] ~= 'SPUBLISH') or ARGV[4] ~= '1' then
    return {'LIMIT'}
end
-- 原普通根材料必须在首写前有界，不能建立pending或消息后才发现证明缺失或预算不成立。
if type(p.RootProof) ~= 'string' or string.len(p.RootProof) == 0 or string.len(p.RootProof) > 16384
        or type(p.RootProofDigest) ~= 'string' or string.len(p.RootProofDigest) ~= 64
        or not string.match(p.RootProofDigest, '^[0-9a-f]+$') then
    return {'LIMIT'}
end
local root, receipts = KEYS[1], KEYS[2]
local ready, leases = KEYS[#KEYS - 1], KEYS[#KEYS]
local control = 3 + count * 3
local watch, completion = KEYS[control], KEYS[control + 1]
local first = control + 2
local failure

-- field 业务作用：按原期望字节预算读取控制字段，异常大字段不能扩大投递证明的分配或读取责任。
-- 参数说明：
-- - key：已经确认类型的原HASH。
-- - name：本阶段允许读取的固定字段名。
-- - limit：原字段的最大合法字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT并阻止写入。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：仅让规范共同非负整数进入时间和连续游标计算，缺失不被补为有效零值。
-- 参数说明：
-- - key：已确认类型的原HASH。
-- - name：本阶段必须存在的有界整数。
-- 返回：精确整数；异常记录STORAGE_MISMATCH，不改变持久材料。
local function number(key, name)
    local text = field(key, name, 16)
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

-- retained 业务作用：要求共享索引、消息与原分片覆盖固定业务等待和本次receipt责任，投递不能自动续期。
-- 参数说明：
-- - key：已经确认类型或允许缺席的新共享坐标。
-- - remaining：本次必须覆盖的剩余毫秒。
-- 返回：永久、足够寿命或允许新建时为true；已有短寿命拒绝。
local function retained(key, remaining)
    local ttl = redis.call('PTTL', key)
    return ttl == -1 or ttl == -2 or ttl > remaining
end

-- streamId 业务作用：按完整uint64十进制域识别消息ID，不用Lua浮点截断合法Stream坐标。
-- 参数说明：
-- - id：原消息ID文本，不能为零ID。
-- 返回：两部分均规范且未越界时为true，否则拒绝。
local function streamId(id)
    if type(id) ~= 'string' or id == '0-0' or string.len(id) > 41 then
        return false
    end
    local left, right = string.match(id, '^([0-9]+)%-([0-9]+)$')
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or string.len(part) > 20
                or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or (string.len(part) == 20 and part > '18446744073709551615') then
            return false
        end
    end
    return true
end

-- PENDING_REASSIGNMENT

-- 全部读取和发布坐标先核类型，后片损坏不能留在前片XADD之后才被发现。
if redis.call('TYPE', root).ok ~= 'hash' or redis.call('TYPE', watch).ok ~= 'zset'
        or redis.call('TYPE', completion).ok ~= 'stream' then
    return {'STORAGE_MISMATCH'}
end
local receiptType = redis.call('TYPE', receipts).ok
if receiptType ~= 'none' and receiptType ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
local readyType = redis.call('TYPE', ready).ok
if readyType ~= 'none' and readyType ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
local leaseType = redis.call('TYPE', leases).ok
if leaseType ~= 'none' and leaseType ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
for seq = 0, total - 1 do
    local key, inbox = KEYS[first + seq * 3], KEYS[first + seq * 3 + 1]
    if redis.call('TYPE', key).ok ~= 'hash' then
        return {'INCOMPLETE'}
    end
    local kind = redis.call('TYPE', inbox).ok
    if kind ~= 'none' and kind ~= 'stream' then
        return {'STORAGE_MISMATCH'}
    end
end
for offset = 0, count - 1 do
    for coordinate = 0, 2 do
        if KEYS[3 + offset * 3 + coordinate] ~= KEYS[first + (start + offset) * 3 + coordinate] then
            return {'IDENTITY_MISMATCH'}
        end
    end
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local waitDeadline, committed = tonumber(p.WaitDeadline), tonumber(p.CommittedAt)
local proof, priorWait, timeout = tonumber(p.OrdinaryProofAt), tonumber(p.PriorWaitingAt), tonumber(p.ReceiptTimeout)
local minimumBucketNow = tonumber(p.MinimumBucketNow)
local startDelay = tonumber(p.StartDelay)
if now <= 0 or now > maximum or not proof or proof <= 0 or proof > maximum
        or not priorWait or priorWait <= 0 or proof < priorWait
        or not p.ProofBudgetMillis or p.ProofBudgetMillis <= 0 or p.ProofBudgetMillis > 30000
        or not minimumBucketNow or minimumBucketNow <= 0 or now < minimumBucketNow
        or now - proof > p.ProofBudgetMillis + p.DriftMillis
        or now < proof - p.DriftMillis or not committed or committed <= 0 or now < committed
        or not waitDeadline or waitDeadline <= committed or waitDeadline > maximum
        or not timeout or timeout <= 0 or timeout > maximum or now > maximum - timeout
        or not startDelay or startDelay <= 0 or startDelay > maximum or startDelay % 1 ~= 0
        or string.format('%.0f', startDelay) ~= p.StartDelay then
    return {'CLOCK_MISMATCH'}
end
-- 普通根的当前证明不能续期，桶自身还必须处于原固定等待内；精确加法不能产生越界receipt。
if now >= waitDeadline then
    return {'DEADLINE_EXPIRED'}
end
if field(root, 'state', 32) ~= 'COMMITTED' then
    return {failure or 'STATE_MISMATCH'}
end
for name, expected in pairs(p.Root) do
    if field(root, name, string.len(expected)) ~= expected then
        return {failure or 'CONFLICT'}
    end
end
local created = number(root, 'createdAt')
local nextWatch = number(root, 'nextWatchAt')
-- 多批投递可横跨合法看门检查；两处坐标须一致，推进后的看门点不能延长本批使用的原等待期限。
if created <= 0 or created > committed or number(root, 'committedAt') ~= committed
        or number(root, 'commitPreparedAt') ~= committed or number(root, 'createdShardCount') ~= total
        or field(root, 'commitEventId', 41) ~= p.CompletionID
        or nextWatch < committed
        or tonumber(redis.call('ZSCORE', watch, ARGV[2])) ~= nextWatch or ARGV[2] ~= p.Root.fanoutId then
    return {failure or 'STORAGE_MISMATCH'}
end
local rootCounters, terminalCounters = {}, {}
local counterNames = {'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}
local terminalCount = 0
-- 根计数不能代替各片真实终态，先封规范范围，完整原序分类结束后再逐项复验。
for _, name in ipairs(counterNames) do
    local value = number(root, name)
    if value > total then
        return {failure or 'STATE_MISMATCH'}
    end
    rootCounters[name], terminalCounters[name] = value, 0
    terminalCount = terminalCount + value
end
if terminalCount >= total then
    return {'STATE_MISMATCH'}
end

for i, digest in ipairs(p.AddMarkers) do
    if field(root, 'shardBatch:' .. tostring(i - 1), 64) ~= digest then
        return {failure or 'PLAN_MISMATCH'}
    end
end
local cursor = number(root, 'deliveryCursor')
local markerName = 'deliveryBatch:' .. tostring(index)
local marker = field(root, markerName, 131072)
local adopted = marker ~= nil
if cursor ~= start and cursor ~= start + count then
    return {failure or 'INTENT_MISMATCH'}
end
if (adopted and cursor ~= start + count) or (not adopted and cursor ~= start)
        or redis.call('HEXISTS', root, 'deliveryPendingIndex') ~= 0
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') ~= 0 then
    return {'INCOMPLETE'}
end
local planIntent = field(root, 'deliveryPlanIntentDigest', 64)
if (start == 0 and not adopted and planIntent ~= nil)
        or ((start > 0 or adopted) and planIntent ~= p.PlanIntent) then
    return {failure or 'INTENT_MISMATCH'}
end
local rootProof = field(root, 'deliveryRootProof', 16384)
local rootProofDigest = field(root, 'deliveryRootProofDigest', 64)
-- 原证明在首次pending同次建立，后续必须保持全部原字节；缺失或单边预存不能被重复投递补成新权威。
if (start == 0 and not adopted and (rootProof ~= nil or rootProofDigest ~= nil))
        or ((start > 0 or adopted) and (rootProof ~= p.RootProof or rootProofDigest ~= p.RootProofDigest)) then
    return {failure or 'INTENT_MISMATCH'}
end
local previousMessages = {}
for i, known in ipairs(p.Previous) do
    if known.Index ~= i - 1 or field(root, 'deliveryBatch:' .. tostring(i - 1), 131072) ~= known.Marker then
        return {failure or 'INTENT_MISMATCH'}
    end
    local record = cjson.decode(known.Marker)
    local finish = tonumber(record[4])
    local begin = (i - 1) * p.AddBatchSize
    if finish ~= begin + #record[5] or finish > start then
        return {'INTENT_MISMATCH'}
    end
    for offset, id in ipairs(record[5]) do
        previousMessages[begin + offset] = {id, record[3], record[2]}
    end
end
local ids, deliveredAt, deadline = {}, now, now + timeout
if adopted then
    local decoded, record = pcall(cjson.decode, marker)
    if not decoded or type(record) ~= 'table' or #record ~= 5
            or type(record[1]) ~= 'string' or type(record[2]) ~= 'string'
            or type(record[3]) ~= 'string' or type(record[4]) ~= 'string'
            or type(record[5]) ~= 'table' then
        return {'INTENT_MISMATCH'}
    end
    for _, text in ipairs({record[2], record[3], record[4]}) do
        if string.len(text) > 16 or not string.match(text, '^[1-9][0-9]*$') then
            return {'INTENT_MISMATCH'}
        end
    end
    deliveredAt, deadline, ids = tonumber(record[2]), tonumber(record[3]), record[5]
    if record[1] ~= p.BatchIntent or record[4] ~= tostring(cursor) or #ids ~= count
            or not deliveredAt or deliveredAt < committed or deliveredAt < priorWait - p.DriftMillis
            or deliveredAt > now or deliveredAt > maximum - timeout
            or deadline ~= deliveredAt + timeout then
        return {'INTENT_MISMATCH'}
    end
    -- 采用只确认本入口保存的规范完整账，等价JSON或非消息类型不能变成新的已知批次证明。
    if cjson.encode(record) ~= marker then
        return {'INTENT_MISMATCH'}
    end
    for offset, id in ipairs(ids) do
        if not streamId(id) then
            return {'INTENT_MISMATCH'}
        end
        previousMessages[start + offset] = {id, record[3], record[2]}
    end
end
local capabilityText = field(root, 'capabilityCursor', 16)
-- 已确认的能力轮询与初投独立，只容许规范的原根游标，不把未知字段计入已完成证明。
if capabilityText and number(root, 'capabilityCursor') > total then
    return {failure or 'STORAGE_MISMATCH'}
end
local expectedFields = 38 + #p.AddMarkers + (capabilityText and 1 or 0)
if start > 0 or adopted then
    expectedFields = expectedFields + 3 + index + (adopted and 1 or 0)
end
-- 先封闭根字段预算再枚举规范分片fence；其它控制字段不能借执行历史混入本次发布。
local actualFields = redis.call('HLEN', root)
if failure or actualFields < expectedFields or actualFields > expectedFields + total then
    return {failure or 'STORAGE_MISMATCH'}
end
local fences, fenceCount = {}, 0
-- 固定序号封闭可读字段名，未知字段只由总数字段拒绝，不复制其名称或内容。
for seq = 0, cursor - 1 do
    local name = 'fence:' .. tostring(seq)
    if redis.call('HEXISTS', root, name) ~= 0 then
        local token = number(root, name)
        if token <= 0 then
            return {failure or 'STORAGE_MISMATCH'}
        end
        fences[seq] = token
        fenceCount = fenceCount + 1
    end
end
if actualFields ~= expectedFields + fenceCount then
    return {'STORAGE_MISMATCH'}
end
local lease = tonumber(p.LeaseMillis)
if type(p.LeaseMillis) ~= 'string' or not lease or lease <= 0 or lease > maximum
        or not string.match(p.LeaseMillis, '^[1-9][0-9]*$')
        or string.format('%.0f', lease) ~= p.LeaseMillis then
    return {'LIMIT'}
end

local remaining = math.max(waitDeadline, deadline) - now
for _, key in ipairs({root, watch, completion, receipts, ready, leases}) do
    if not retained(key, remaining) then
        return {'RETENTION_LIMIT'}
    end
end
if not streamId(p.CompletionID) then
    return {'STORAGE_MISMATCH'}
end
local entries = redis.call('XRANGE', completion, p.CompletionID, p.CompletionID, 'COUNT', 1)
local event = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[2], 'rootRunId', p.Root.rootRunId,
    'commitIntentDigest', p.Root.commitIntentDigest, 'shardPlanDigest', p.Root.shardPlanDigest}
if #entries ~= 1 or entries[1][1] ~= p.CompletionID or #entries[1][2] ~= #event then
    return {'STORAGE_MISMATCH'}
end
for i, value in ipairs(event) do
    if entries[1][2][i] ~= value then
        return {'STORAGE_MISMATCH'}
    end
end
local memberFields = {'shardIndex', 'fanoutId', 'rootRunId', 'workerName', 'contractRevision',
    'schemaId', 'wireCodec', 'shardTotal', 'seq', 'executionKey', 'targetNodeIdentity',
    'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId', 'parameterPayload'}
local receiptLimit = number(root, 'fanoutReceiptMaxRetries')
for seq = 0, total - 1 do
    local key, inbox = KEYS[first + seq * 3], KEYS[first + seq * 3 + 1]
    local values = p.Members[seq + 1]
    if #values ~= 15 or values[1] ~= tostring(seq) or values[9] ~= tostring(seq)
            or values[2] ~= ARGV[2] or string.len(values[15]) > math.floor((p.SingleLimit + 2) / 3) * 4 then
        return {'LIMIT'}
    end
    local published = previousMessages[seq + 1]
    local epoch = number(key, 'assignmentEpoch')
    local reassigned = epoch > 0
    if reassigned and (not published or p.Root.failurePolicy == 'STRICT_SNAPSHOT') then
        return {failure or 'CONFLICT'}
    end
    -- 原正文逐字节与原Add私有材料比较，保留摘要相同不能掩盖被替换的持久参数。
    for i, name in ipairs(memberFields) do
        if (not reassigned or i < 11 or i > 13) and field(key, name, string.len(values[i])) ~= values[i] then
            return {failure or 'CONFLICT'}
        end
    end
    local expected = {
        snapshotId = p.Root.snapshotId,
        schedulerQualifier = p.Root.schedulerQualifier,
        protocolVersion = p.Protocol,
        shardPlanDigest = p.Root.shardPlanDigest,
        shardBatchDigest = p.AddMarkers[math.floor(seq / p.AddBatchSize) + 1],
    }
    for name, value in pairs(expected) do
        if field(key, name, string.len(value)) ~= value then
            return {failure or 'CONFLICT'}
        end
    end
    local receiptCount = number(key, 'receiptRetryCount')
    -- 已投递片保留真实接收重发历史，未投递片仍没有该历史；普通策略不能借投递采用绕过原根的重发上限。
    if failure or receiptCount > 2147483647 or receiptLimit > 2147483647
            or (p.Root.failurePolicy ~= 'STRICT_SNAPSHOT' and receiptCount > receiptLimit)
            or (not published and receiptCount ~= 0) then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local score = redis.call('ZSCORE', receipts, ARGV[2] .. ':' .. tostring(seq))
    local readyScore = redis.call('ZSCORE', ready, ARGV[2] .. ':' .. tostring(seq))
    local leaseScore = redis.call('ZSCORE', leases, ARGV[2] .. ':' .. tostring(seq))
    local state = field(key, 'state', 32)
    local capacityText = field(key, 'capacityDeferredAt', 16)
    local capacityAt = capacityText and number(key, 'capacityDeferredAt') or nil
    local capacityFields = capacityText and 1 or 0
    local wakeups = number(key, 'readyWakeupCount')
    local skipReason = state == 'SKIPPED' and field(key, 'resultSummary', 20) or nil
    local capacitySkipped = skipReason == 'CAPACITY_TARGET_LOST'
    -- 容量起点只属于未持权的 Ready 或因真实失联已终止的分片，保留它是为了复验跳过来源。
    if wakeups > 2147483647 or (capacitySkipped and (not capacityAt or wakeups == 0))
            or (capacityText and ((state ~= 'RECEIVED' and not capacitySkipped) or capacityAt <= 0 or capacityAt > now)) then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local executed = false
    local awaitingCapability = state == 'AWAITING_CAPABILITY' and field(key, 'errorType', 19) == 'NO_CAPABLE_EXECUTOR'
    if reassigned or awaitingCapability then
        -- 首投账仍指向旧代次，本片分类须与根计数一致后才能沿原游标投递其它分片。
        local class = reassignedTerminalCounters[state]
        local expired = state == 'AWAITING_CAPABILITY' and field(key, 'errorType', 19) == 'LEASE_EXPIRED'
        local receiveDelay = (state == 'RECEIVED' or state == 'RUNNING' or class or expired) and startDelay or nil
        local leaseDuration = state == 'RUNNING' and lease or nil
        if not published
                or (state ~= 'AWAITING_RECEIPT' and not receiveDelay and not awaitingCapability)
                or not reassignedHandoff(key, p.Root.failurePolicy, epoch, fences[seq], now, tonumber(published[3]),
                tonumber(p.ReceiptTimeout), receiptLimit, score, readyScore, leaseScore, receiveDelay, leaseDuration, state) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        if class then
            local name = counterNames[class]
            terminalCounters[name] = terminalCounters[name] + 1
        end
    elseif field(key, 'assignmentCount', 1) ~= '1' then
        return {failure or 'CONFLICT'}
    elseif published then
        local currentReceiptDeadline = number(key, 'receiptDeadlineAt')
        local initialReceiptDeadline = tonumber(published[2])
        -- 初投账固定消息和最初截止，当前截止只可随同一分配的合法重发前进；后继执行也不重写该历史。
        if not streamId(published[1]) or field(key, 'inboxMessageId', 41) ~= published[1]
                or failure or currentReceiptDeadline <= 0
                or (receiptCount == 0 and currentReceiptDeadline ~= initialReceiptDeadline)
                or (receiptCount > 0 and currentReceiptDeadline <= initialReceiptDeadline) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        if state == 'AWAITING_RECEIPT' then
            if tonumber(score) ~= currentReceiptDeadline or readyScore or leaseScore or fences[seq] or wakeups ~= 0
                    or field(key, 'attempt', 1) ~= '0' or redis.call('HLEN', key) ~= 28 then
                return {failure or 'STORAGE_MISMATCH'}
            end
        elseif state == 'RECEIVED' or state == 'RUNNING' then
            local receivedAt = number(key, 'receivedAt')
            local visibleAt = number(key, 'startVisibleAt')
            local attempt = number(key, 'attempt')
            local receiver = values[11] .. ':' .. values[12]
            local history = (state == 'RECEIVED' and attempt > 0) or (state == 'RUNNING' and attempt > 1)
            -- Ready唤醒和容量会改写可见时刻，投递沿当前计数与真实接收、执行因果观察，不代替执行节点的重试定义。
            if receivedAt <= 0 or receivedAt < tonumber(published[3]) or receivedAt > now
                    or receivedAt > maximum - startDelay or attempt > 2147483647
                    or field(key, 'receivedByExecutorId', string.len(receiver)) ~= receiver or score
                    or visibleAt < receivedAt
                    or (capacityAt and (capacityAt < receivedAt or visibleAt < capacityAt))
                    or (state == 'RECEIVED' and not history and not capacityAt
                        and ((wakeups == 0 and visibleAt ~= receivedAt + startDelay)
                            or (wakeups > 0 and visibleAt <= receivedAt + startDelay))) then
                return {failure or 'STORAGE_MISMATCH'}
            end
            executed = history or state == 'RUNNING'
            if history then
                -- 大摘要不进入投递材料，只核对封闭字段与共同输入上限，避免节点保留配置差异扩张或阻断历史观察。
                local summary = redis.call('HEXISTS', key, 'resultSummary') == 1
                local retry = summary and field(key, 'resultCode', 5) == 'RETRY'
                    and redis.call('HSTRLEN', key, 'resultSummary') <= 16777216
                local expired = state == 'RECEIVED' and field(key, 'errorType', 13) == 'LEASE_EXPIRED'
                local bareExpiry = expired and not summary and redis.call('HEXISTS', key, 'resultCode') == 0
                local fields = bareExpiry and 1 or (expired and 3 or 2)
                -- 原生过期撤权可能没有业务结果；已有结果必须来自上一次完整重试，两种形态都依赖下方的原执行与 Ready 事实。
                if (not bareExpiry and (not retry or expired and attempt <= 1))
                        or redis.call('HLEN', key) ~= 35 + fields + capacityFields then
                    return {failure or 'STORAGE_MISMATCH'}
                end
            end
            if state == 'RECEIVED' then
                if tonumber(readyScore) ~= visibleAt or leaseScore then
                    return {failure or 'STORAGE_MISMATCH'}
                end
                if history then
                    local token = number(key, 'attemptToken')
                    local startedAt = number(key, 'startedAt')
                    if token <= 0 or fences[seq] ~= token or startedAt < receivedAt
                            or startedAt >= visibleAt or startedAt > now
                            or (capacityAt and capacityAt < startedAt)
                            or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= '' then
                        return {failure or 'STORAGE_MISMATCH'}
                    end
                elseif fences[seq] or attempt ~= 0 or redis.call('HLEN', key) ~= 31 + capacityFields then
                    return {failure or 'STORAGE_MISMATCH'}
                end
            else
                local startedAt = number(key, 'startedAt')
                local leaseUntil = number(key, 'leaseUntil')
                local token = number(key, 'attemptToken')
                -- 当前租约可以续期，采用历史前缀不重置开始时刻，也不复活已经过期的本地owner。
                if readyScore or attempt <= 0 or token <= 0 or fences[seq] ~= token
                        or field(key, 'owner', string.len(receiver)) ~= receiver
                        or startedAt < visibleAt or startedAt > now or startedAt > maximum - lease
                        or leaseUntil < startedAt + lease or leaseUntil - now > lease
                        or tonumber(leaseScore) ~= leaseUntil
                        or (not history and redis.call('HLEN', key) ~= 35) then
                    return {failure or 'STORAGE_MISMATCH'}
                end
            end
        elseif state == 'AWAITING_CAPABILITY' then
            local attempt, token = number(key, 'attempt'), number(key, 'attemptToken')
            local receivedAt, visibleAt = number(key, 'receivedAt'), number(key, 'startVisibleAt')
            local startedAt = number(key, 'startedAt')
            local receiver = values[11] .. ':' .. values[12]
            local hasSummary = redis.call('HEXISTS', key, 'resultSummary') == 1
            -- 到期撤权允许原投递批继续，其运行历史、原 fencing 与退出的索引共同证明这段等候。
            if p.Root.failurePolicy ~= 'REASSIGN_ON_FAILURE' or field(key, 'errorType', 13) ~= 'LEASE_EXPIRED'
                    or attempt <= 0 or attempt > 2147483647 or token <= 0 or fences[seq] ~= token
                    or not receivedAt or receivedAt < tonumber(published[3]) or receivedAt > now or visibleAt < receivedAt
                    or startedAt < visibleAt or startedAt > now or field(key, 'receivedByExecutorId', #receiver) ~= receiver
                    or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= '' or score or readyScore or leaseScore
                    or (hasSummary and (field(key, 'resultCode', 5) ~= 'RETRY' or redis.call('HSTRLEN', key, 'resultSummary') > 16777216))
                    or redis.call('HLEN', key) ~= 36 + (hasSummary and 2 or 0) then
                return {failure or 'STORAGE_MISMATCH'}
            end
            executed = true
        elseif skipReason == 'RECEIPT_TIMEOUT' then
            local finished = number(key, 'finishedAt')
            -- 已耗尽的原收件可以先于后续批次完成，保留首投消息历史且只以完整跳过状态计入根。
            if p.Root.failurePolicy ~= 'BEST_EFFORT' or receiptCount ~= receiptLimit
                    or finished < currentReceiptDeadline or finished > now
                    or field(key, 'attempt', 1) ~= '0' or wakeups ~= 0 or fences[seq] or score or readyScore or leaseScore
                    or field(key, 'resultCode', 7) ~= 'SKIPPED'
                    or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                    or redis.call('HLEN', key) ~= 33 then
                return {failure or 'STORAGE_MISMATCH'}
            end
            terminalCounters.skippedCount = terminalCounters.skippedCount + 1
            executed = true
        elseif skipReason == 'START_TIMEOUT' or capacitySkipped then
            local finished = number(key, 'finishedAt')
            local received, visible = number(key, 'receivedAt'), number(key, 'startVisibleAt')
            local attempt = number(key, 'attempt')
            local receiver = values[11] .. ':' .. values[12]
            local expiry = field(key, 'errorType', 13)
            local fields = 36 + capacityFields
            local historyValid = not fences[seq] and not expiry and received <= maximum - startDelay
                and (capacitySkipped or (wakeups == 0 and visible == received + startDelay
                    or wakeups > 0 and visible > received + startDelay))
            if attempt > 0 then
                local started, token = number(key, 'startedAt'), number(key, 'attemptToken')
                fields = 38 + (expiry and 1 or 0) + capacityFields
                historyValid = token > 0 and fences[seq] == token and started >= received and started < visible
                    and (not expiry or expiry == 'LEASE_EXPIRED') and (not capacityAt or capacityAt >= started)
            end
            -- 已跳过的旧 Ready 仍依赖同一消息和真实接收历史，不能借后批采用掩盖保留的执行权。
            if p.Root.failurePolicy ~= 'BEST_EFFORT' or received < tonumber(published[3]) or received <= 0
                    or visible < received or finished < visible or finished > now or not historyValid or attempt > 2147483647
                    or (capacityAt and (capacityAt < received or visible <= capacityAt))
                    or field(key, 'receivedByExecutorId', #receiver) ~= receiver
                    or field(key, 'resultCode', 7) ~= 'SKIPPED'
                    or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                    or score or readyScore or leaseScore or redis.call('HLEN', key) ~= fields then
                return {failure or 'STORAGE_MISMATCH'}
            end
            terminalCounters.skippedCount = terminalCounters.skippedCount + 1
            executed = true
        elseif state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD' or state == 'CANCELLED' then
            local receivedAt, visibleAt = number(key, 'receivedAt'), number(key, 'startVisibleAt')
            local startedAt, finishedAt = number(key, 'startedAt'), number(key, 'finishedAt')
            local attempt, token = number(key, 'attempt'), number(key, 'attemptToken')
            local receiver = values[11] .. ':' .. values[12]
            local result = field(key, 'resultCode', 14)
            local hasSummary = redis.call('HEXISTS', key, 'resultSummary') == 1
            local expired = state == 'DEAD' and result == 'LEASE_EXPIRED' and field(key, 'errorType', 13) == 'LEASE_EXPIRED'
            -- 执行终态须完整退出租约和唤醒索引，裸state、根计数或消息缺席都不能单独作为完成证明。
            if attempt <= 0 or attempt > 2147483647 or token <= 0 or fences[seq] ~= token
                    or receivedAt < tonumber(published[3]) or receivedAt <= 0 or receivedAt > now
                    or receivedAt > maximum - startDelay or visibleAt < receivedAt
                    or startedAt < visibleAt or finishedAt < startedAt or finishedAt > now
                    or field(key, 'receivedByExecutorId', #receiver) ~= receiver
                    or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                    or score or readyScore or leaseScore or redis.call('HLEN', key) ~= 38 + (expired and hasSummary and 1 or 0)
                    or not expired and not hasSummary
                    or redis.call('HSTRLEN', key, 'resultSummary') > 16777216
                    or (state == 'SUCCEEDED' and result ~= 'SUCCESS')
                    or (state == 'FAILED' and result ~= 'FAIL_PERMANENT' and result ~= 'TIMEOUT')
                    or (state == 'DEAD' and result ~= 'RETRY' and not expired)
                    or (state == 'CANCELLED' and result ~= 'CANCELLED') then
                return {failure or 'STORAGE_MISMATCH'}
            end
            local counter = state == 'SUCCEEDED' and 'successCount' or (state == 'FAILED' and 'failedCount'
                    or (state == 'DEAD' and 'deadCount' or 'cancelledCount'))
            terminalCounters[counter] = terminalCounters[counter] + 1
            executed = true
        else
            return {failure or 'CONFLICT'}
        end
        local messages = redis.call('XRANGE', inbox, published[1], published[1], 'COUNT', 1)
        local message = {'fanoutId', ARGV[2], 'seq', tostring(seq), 'assignmentEpoch', '0',
            'shardRunId', p.ShardRunIDs[seq + 1], 'schedulerQualifier', p.Root.schedulerQualifier}
        -- 原执行器可以在确认后退出消息；只有完整执行历史可凭原冻结账观察缺席，初投仍必须原消息。
        if #messages == 0 then
            if not executed or redis.call('TYPE', inbox).ok ~= 'stream' then
                return {'STORAGE_MISMATCH'}
            end
        else
            if #messages ~= 1 or messages[1][1] ~= published[1] or #messages[1][2] ~= 10 then
                return {'STORAGE_MISMATCH'}
            end
            for i = 1, 10 do
                if message[i] and messages[1][2][i] ~= message[i] then
                    return {'STORAGE_MISMATCH'}
                end
            end
        end
    elseif state ~= 'AWAITING_RECEIPT' or field(key, 'attempt', 1) ~= '0' or fences[seq] or wakeups ~= 0
            or leaseScore or redis.call('HLEN', key) ~= 26
            or redis.call('HEXISTS', key, 'inboxMessageId') ~= 0
            or redis.call('HEXISTS', key, 'receiptDeadlineAt') ~= 0 or score or readyScore then
        return {'INCOMPLETE'}
    end
    if not retained(key, remaining) or not retained(inbox, remaining) then
        return {'RETENTION_LIMIT'}
    end
    if seq >= start and seq < start + count then
        local arg = 5 + (seq - start) * 4
        if ARGV[arg] ~= tostring(seq) or ARGV[arg + 1] ~= '0'
                or ARGV[arg + 3] ~= p.ReceiptTimeout or ARGV[arg + 2] ~= p.ShardRunIDs[seq + 1]
                or not string.match(ARGV[arg + 2], '^[0-9a-f]+$')
                or string.len(ARGV[arg + 2]) ~= 32 then
            return {'IDENTITY_MISMATCH'}
        end
        if not adopted and redis.call('TYPE', inbox).ok == 'stream' then
            local info = redis.call('XINFO', 'STREAM', inbox)
            for i = 1, #info, 2 do
                if info[i] == 'last-generated-id' and info[i + 1] == '18446744073709551615-18446744073709551615' then
                    return {'STORAGE_MISMATCH'}
                end
            end
        end
    end
end
-- 五类计数必须与完整物理分类逐项相等，不能用总和相同掩盖错误类别或缺席终态。
for _, name in ipairs(counterNames) do
    if terminalCounters[name] ~= rootCounters[name] then
        return {failure or 'STATE_MISMATCH'}
    end
end
if failure then
    return {failure}
end
local nowText = string.format('%.0f', now)
if adopted then
    return {'ADOPTED', nowText, string.format('%.0f', deliveredAt), string.format('%.0f', deadline),
        tostring(cursor), ids, marker}
end
local deadlineText = string.format('%.0f', deadline)
-- 先持久pending再建立消息，后部异常保留不可自动重放的责任，不把缺完整marker当作可以重试的新批。
-- 原普通根合同与pending同次持久化，消息和通知只能沿这一完整证明继续，不能先开放路由再补材料。
redis.call('HSET', root, 'deliveryRootProof', p.RootProof, 'deliveryRootProofDigest', p.RootProofDigest,
    'deliveryPlanIntentDigest', p.PlanIntent,
    'deliveryPendingIndex', tostring(index), 'deliveryPendingDigest', p.BatchIntent)
for offset = 0, count - 1 do
    local seq, key = start + offset, KEYS[3 + offset * 3]
    local id = redis.call('XADD', KEYS[4 + offset * 3], '*', 'fanoutId', ARGV[2],
        'seq', tostring(seq), 'assignmentEpoch', '0', 'shardRunId', ARGV[7 + offset * 4],
        'schedulerQualifier', p.Root.schedulerQualifier)
    ids[offset + 1] = id
    redis.call('HSET', key, 'inboxMessageId', id, 'receiptDeadlineAt', deadlineText)
    redis.call('ZADD', receipts, deadlineText, ARGV[2] .. ':' .. tostring(seq))
end
cursor = start + count
marker = cjson.encode({p.BatchIntent, nowText, deadlineText, tostring(cursor), ids})
-- 完整本批账和连续cursor同次发布，解除pending最后完成；半账或半解除状态均不能采用或补齐。
redis.call('HSET', root, markerName, marker, 'deliveryCursor', tostring(cursor))
redis.call('HDEL', root, 'deliveryPendingIndex', 'deliveryPendingDigest')
-- 通知只跟在持久消息、receipt和完整本批证据之后；通知失败保留Unknown，不能自动重发消息。
for offset, id in ipairs(ids) do
    redis.call(ARGV[3], KEYS[5 + (offset - 1) * 3], ARGV[2] .. '|' .. tostring(start + offset - 1)
        .. '|0|' .. id)
end
return {'OK', nowText, nowText, deadlineText, tostring(cursor), ids, marker}
