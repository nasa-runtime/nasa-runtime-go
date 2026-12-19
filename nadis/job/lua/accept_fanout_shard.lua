-- 业务作用：在完整原消息、分配、当前材料和有限跨槽证明成立后，持久确认接收并最后发送原回执信号。
-- KEYS前五项为root、shard、receipts、ready、receiptChannel，随后为inbox、notify、watch、completion、leases。
-- ARGV前十二项保留原接收合同，末项为不超过32MiB的同次完整材料；确定拒绝均发生在首写之前。
if #KEYS ~= 10 or #ARGV ~= 13 or string.len(ARGV[13]) > 33554432 then
    return {'LIMIT'}
end
local nativeClaim = false
local p = cjson.decode(ARGV[13])
local maximum = 9007199254740991
local failure

-- field 业务作用：在读原控制字段或正文前限制字节数，异常字段不能扩张最终裁决的内存责任。
-- 参数说明：
-- - key：已确认类型的原HASH。
-- - name：本阶段明确读取的固定字段。
-- - limit：该字段允许的原字节预算。
-- 返回：原文本或缺席nil；超量记录LIMIT，不写入或补值。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：仅让规范共同整数进入游标与时间关系，避免空值、科学记数或浮点截断成为接收证据。
-- 参数说明：
-- - text：有界规范十进制文本。
-- - zero：业务字段是否明确允许零值。
-- 返回：精确合法整数；其它材料返回nil，不改变当前状态。
local function integer(text, zero)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (not zero and value == 0)
            or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

-- component 业务作用：兼容原生TIME文本及数值组件，同时限制精确时钟解释的接受域。
-- 参数说明：
-- - value：本次原生秒或微秒组件。
-- - limit：原生文本长度上限。
-- - padded：微秒允许原生零填充。
-- 返回：非负整数；非法类型、小数或文本返回nil，不以本地时钟补值。
local function component(value, limit, padded)
    if type(value) == 'string' then
        if #value == 0 or #value > limit or not string.match(value, '^[0-9]+$')
                or (not padded and #value > 1 and string.sub(value, 1, 1) == '0') then
            return nil
        end
        value = tonumber(value)
    elseif type(value) ~= 'number' then
        return nil
    end
    if not value or value < 0 or value % 1 ~= 0 then
        return nil
    end
    return value
end

-- streamId 业务作用：以完整 uint64 文本校验首投账及当前消息坐标，保留精确序号。
-- 参数说明：
-- - id：首投或当前代次的持久消息 ID。
-- 返回：规范的非零消息 ID 时为 true；非法材料不能参与当前接收。
local function streamId(id)
    if type(id) ~= 'string' or id == '0-0' or #id > 41 then
        return false
    end
    local left, right = string.match(id, '^([0-9]+)%-([0-9]+)$')
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or #part > 20 or (#part > 1 and string.sub(part, 1, 1) == '0')
                or (#part == 20 and part > '18446744073709551615') then
            return false
        end
    end
    return true
end

local root, shard, receipts, ready = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
for _, pair in ipairs({{root, 'hash'}, {shard, 'hash'}, {KEYS[6], 'stream'}, {KEYS[8], 'zset'}, {KEYS[9], 'stream'}}) do
    if redis.call('TYPE', pair[1]).ok ~= pair[2] then
        return {'STORAGE_MISMATCH'}
    end
end
for _, key in ipairs({receipts, ready, KEYS[10]}) do
    local kind = redis.call('TYPE', key).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
end
if ARGV[7] ~= 'PUBLISH' and ARGV[7] ~= 'SPUBLISH' then
    return {'CONTRACT_MISMATCH'}
end
local stamp = redis.call('TIME')
if type(stamp) ~= 'table' or #stamp ~= 2 then
    return {'CLOCK_MISMATCH'}
end
local seconds, micros = component(stamp[1], 13, false), component(stamp[2], 6, true)
if not seconds or not micros or micros >= 1000000 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local rootNow, targetNow = integer(p.RootNow, false), integer(p.TargetNow, false)
local untilAt, wait = integer(p.TargetUntil, false), integer(p.WaitDeadline, false)
local committed = integer(p.CommittedAt, false)
local delay = integer(ARGV[6], false)
if now <= 0 or now > maximum or now % 1 ~= 0 or not rootNow or not targetNow or not untilAt or not wait
        or not committed or not delay or not p.ProofBudget or p.ProofBudget <= 0 or p.ProofBudget > 30000
        or not p.Drift or p.Drift < 0 or p.Drift % 1 ~= 0
        or now < rootNow - p.Drift or now - rootNow > p.ProofBudget + p.Drift
        or now < targetNow - p.Drift or now - targetNow > p.ProofBudget + p.Drift
        or now < committed or (p.SeenState == 'AWAITING_RECEIPT' and now > maximum - delay) then
    return {'CLOCK_MISMATCH'}
end
-- 历史观察不能续期；任一原权威截止到达后，即使分片仍AWAITING也不能建立新的接收承诺。
if now >= wait or now >= untilAt then
    return {'DEADLINE_EXPIRED'}
end
if field(root, 'state', 32) ~= 'COMMITTED' then
    return {failure or 'STATE_MISMATCH'}
end
for name, expected in pairs(p.Root) do
    if field(root, name, string.len(expected)) ~= expected then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
if field(root, 'snapshotPayload', string.len(p.Snapshot)) ~= p.Snapshot
        or (not nativeClaim and (field(root, 'deliveryRootProof', 16384) ~= p.Proof
            or field(root, 'deliveryRootProofDigest', 64) ~= p.ProofDigest))
        or redis.call('HEXISTS', root, 'deliveryPendingIndex') ~= 0
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') ~= 0 then
    return {failure or 'INTENT_MISMATCH'}
end
local cursor = integer(field(root, 'deliveryCursor', 16), false)
local total, batch = p.Total, p.BatchSize
local seq = integer(ARGV[2], true)
if not cursor or not seq or not total or total < 1 or total > 1024 or total % 1 ~= 0
        or not batch or batch < 1 or batch > 1024 or batch % 1 ~= 0
        or cursor < p.MinimumCursor or cursor <= seq or cursor > total
        or (cursor ~= total and cursor % batch ~= 0) then
    return {'INCOMPLETE'}
end
local batches = math.floor((total - 1) / batch) + 1
local published = math.floor((cursor - 1) / batch) + 1
local capabilityText = field(root, 'capabilityCursor', 16)
local capability = integer(capabilityText or '0', true)
-- 能力轮询只移动原有界位置，不能替代任何回执、租约或接收字段。
if not capability or capability > total then
    return {failure or 'STORAGE_MISMATCH'}
end
local baseFields = (nativeClaim and 28 or 38 + batches + 3 + published) + (capabilityText and 1 or 0)
local rootFields = redis.call('HLEN', root)
-- fence是独立分片的执行历史；先封总量再核规范坐标，其它控制字段仍不能借字段数混入根。
if rootFields < baseFields or rootFields > baseFields + total then
    return {'STORAGE_MISMATCH'}
end
-- 相同字段总数不能证明字段集合相同；逐一确认全部规范批次名，防止未知控制替换未选中批次。
-- 这里只检查固定字段是否存在，不复制其它分片的批次正文或任意字段名。
for index = 0, (nativeClaim and 0 or batches) - 1 do
    if redis.call('HEXISTS', root, 'shardBatch:' .. tostring(index)) ~= 1 then
        return {'INCOMPLETE'}
    end
end
for index = 0, (nativeClaim and 0 or published) - 1 do
    if redis.call('HEXISTS', root, 'deliveryBatch:' .. tostring(index)) ~= 1 then
        return {'INCOMPLETE'}
    end
end
local fences, fenceCount = {}, 0
-- 按已发布序号读取固定fence名，损坏HASH的任意超长字段名不会进入枚举回复。
for index = 0, cursor - 1 do
    local name = 'fence:' .. tostring(index)
    if redis.call('HEXISTS', root, name) ~= 0 then
        local token = integer(field(root, name, 16), false)
        if not token then
            return {failure or 'STORAGE_MISMATCH'}
        end
        fences[index] = token
        fenceCount = fenceCount + 1
    end
end
if rootFields ~= baseFields + fenceCount then
    return {'STORAGE_MISMATCH'}
end
local terminal = 0
-- 根计数只裁决当前尚未完成的控制边界；当前片的消息、合同和执行权仍须独立成立，不以计数替代其它片的物理证明。
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    local count = integer(field(root, name, 16), true)
    if not count or count > total then
        return {failure or 'STATE_MISMATCH'}
    end
    terminal = terminal + count
end
if terminal >= total then
    return {'STATE_MISMATCH'}
end

local created = integer(field(root, 'createdAt', 16), false)
local nextWatch = integer(field(root, 'nextWatchAt', 16), false)
-- 接收须兼容原根已推进的成对看门坐标，原提交事件、投递回执和分片权威仍由各自证据核对。
if not created or created > committed or integer(field(root, 'createdShardCount', 16), false) ~= total
        or field(root, 'committedAt', 16) ~= p.CommittedAt
        or (not nativeClaim and field(root, 'commitPreparedAt', 16) ~= p.CommittedAt)
        or not nextWatch or nextWatch < committed
        or (not nativeClaim and field(root, 'commitEventId', 41) ~= p.CompletionID)
        or tonumber(redis.call('ZSCORE', KEYS[8], ARGV[1])) ~= nextWatch then
    return {failure or 'STORAGE_MISMATCH'}
end
local batchIndex = math.floor(seq / batch)
local batchDigest
if nativeClaim then
    -- 原生提交事件和首投收件已在同一脚本复验，不能把另一批次的完整观察移接至本次分片。
    if nativeClaim.root ~= root or nativeClaim.keys[5 + 2 * seq] ~= shard
            or nativeClaim.event ~= p.CompletionID or nativeClaim.committed ~= p.CommittedAt
            or redis.call('HEXISTS', shard, 'shardPlanDigest') ~= 0
            or redis.call('HEXISTS', shard, 'shardBatchDigest') ~= 0 then
        return {'IDENTITY_MISMATCH'}
    end
else
    local events = redis.call('XRANGE', KEYS[9], p.CompletionID, p.CompletionID, 'COUNT', 1)
    local event = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', p.Root.rootRunId,
        'commitIntentDigest', p.Root.commitIntentDigest, 'shardPlanDigest', p.Root.shardPlanDigest}
    if #events ~= 1 or events[1][1] ~= p.CompletionID or #events[1][2] ~= #event then
        return {'STORAGE_MISMATCH'}
    end
    for i, value in ipairs(event) do
        if events[1][2][i] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    batchDigest = field(root, 'shardBatch:' .. tostring(batchIndex), 64)
    if not batchDigest or #batchDigest ~= 64 or not string.match(batchDigest, '^[0-9a-f]+$') then
        return {failure or 'INTENT_MISMATCH'}
    end
end
local readyAdvanced, priorVisible = false, nil
if p.Starting == true and not p.Loading and p.SeenState == 'RECEIVED' then
    local wakeups = integer(p.Shard.readyWakeupCount, true)
    local currentWakeups = field(shard, 'readyWakeupCount', 16)
    local currentCount = integer(currentWakeups, true)
    local visible = integer(p.StartVisibleAt, false)
    local currentVisible = field(shard, 'startVisibleAt', 16)
    local currentAt = integer(currentVisible, false)
    if wakeups and currentCount and currentCount > wakeups and currentCount <= 2147483647
            and visible and currentAt and currentAt > visible then
        -- 只重读唤醒可变的两项。其余身份、容量、接收、fence 和实际 Ready 索引仍须通过原门禁；对旧观察不发送领取。
        readyAdvanced, priorVisible = true, visible
        p.Shard.readyWakeupCount, p.StartVisibleAt = currentWakeups, currentVisible
    end
end
for name, expected in pairs(p.Shard) do
    if field(shard, name, string.len(expected)) ~= expected then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
if field(shard, 'state', 32) ~= p.SeenState
        or field(shard, 'parameterPayload', string.len(p.ParameterPayload)) ~= p.ParameterPayload
        or (not nativeClaim and (field(shard, 'shardPlanDigest', 64) ~= p.Root.shardPlanDigest
            or field(shard, 'shardBatchDigest', 64) ~= batchDigest)) then
    return {failure or 'IDENTITY_MISMATCH'}
end
local deliveredAt, receiptDeadline
local timeout = integer(p.Root.fanoutReceiptTimeoutMs, false)
local reassigned = ARGV[5] ~= '0'
if nativeClaim then
    -- 原生首投的截止来自同一次 Redis TIME，消息在此后追加。重发只更新截止，不能早于原提交。
    local messageAt = integer(string.match(p.Shard.inboxMessageId, '^([0-9]+)%-'), false)
    local deadline = integer(p.Shard.receiptDeadlineAt, false)
    if not messageAt or not deadline or not timeout or deadline - timeout < committed
            or deadline - timeout > now or (p.Shard.receiptRetryCount == '0' and deadline - timeout > messageAt) then
        return {'STORAGE_MISMATCH'}
    end
    deliveredAt, receiptDeadline = committed, deadline
else
    local marker = field(root, 'deliveryBatch:' .. tostring(batchIndex), 131072)
    if not marker then
        return {failure or 'INCOMPLETE'}
    end
    local decoded, ledger = pcall(cjson.decode, marker)
    if not decoded or type(ledger) ~= 'table' or #ledger ~= 5 or type(ledger[1]) ~= 'string'
            or #ledger[1] ~= 64 or not string.match(ledger[1], '^[0-9a-f]+$')
            or type(ledger[5]) ~= 'table' or cjson.encode(ledger) ~= marker then
        return {'INTENT_MISMATCH'}
    end
    deliveredAt, receiptDeadline = integer(ledger[2], false), integer(ledger[3], false)
    local finish = integer(ledger[4], false)
    local begin = batchIndex * batch
    local initialMessage = ledger[5][seq - begin + 1]
    if not deliveredAt or not receiptDeadline or not finish or not timeout or deliveredAt < committed or deliveredAt > now
            or deliveredAt > maximum - timeout or receiptDeadline ~= deliveredAt + timeout
            or finish ~= math.min(begin + batch, total) or #ledger[5] ~= finish - begin or finish > cursor
            or not streamId(initialMessage) or (not reassigned and initialMessage ~= p.Shard.inboxMessageId) then
        return {'INTENT_MISMATCH'}
    end
end
local receiptCount = integer(p.Shard.receiptRetryCount, true)
local currentReceiptDeadline = integer(p.Shard.receiptDeadlineAt, false)
local maximumReceipts = integer(p.Root.fanoutReceiptMaxRetries, true)
-- 首投账固定原物理位置，新代次使用其实际持久收件时刻；首次分配仍沿同一消息的重发历史校验截止。
if not receiptCount or receiptCount > 2147483647 or not currentReceiptDeadline
        or not maximumReceipts or maximumReceipts > 2147483647
        or (p.Root.failurePolicy ~= 'STRICT_SNAPSHOT' and receiptCount > maximumReceipts)
        or (reassigned and (currentReceiptDeadline - timeout < deliveredAt or currentReceiptDeadline - timeout > now))
        or (not reassigned and receiptCount == 0 and currentReceiptDeadline ~= receiptDeadline)
        or (not nativeClaim and not reassigned and receiptCount > 0 and currentReceiptDeadline <= receiptDeadline) then
    return {'STORAGE_MISMATCH'}
end
local messages = redis.call('XRANGE', KEYS[6], p.Shard.inboxMessageId, p.Shard.inboxMessageId, 'COUNT', 1)
local messagePresent = #messages > 0
if messagePresent then
    local message = {'fanoutId', ARGV[1], 'seq', ARGV[2], 'assignmentEpoch', ARGV[5],
        'shardRunId', p.ShardRunID, 'schedulerQualifier', ARGV[8]}
    if #messages ~= 1 or messages[1][1] ~= p.Shard.inboxMessageId or #messages[1][2] ~= 10 then
        return {'STORAGE_MISMATCH'}
    end
    for i, value in ipairs(message) do
        if value and messages[1][2][i] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    local shardRun = messages[1][2][8]
    if type(shardRun) ~= 'string' or #shardRun ~= 32 or not string.match(shardRun, '^[0-9a-f]+$') then
        return {'STORAGE_MISMATCH'}
    end
end
local member = ARGV[1] .. ':' .. ARGV[2]
local receipt = redis.call('ZSCORE', receipts, member)
local readyScore = redis.call('ZSCORE', ready, member)
local leaseScore = redis.call('ZSCORE', KEYS[10], member)
if leaseScore and not (p.Starting == true and p.SeenState == 'RUNNING') then
    return {'STATE_MISMATCH'}
end

-- REASSIGNED_RECEIPT

if reassigned then
    -- 当前改派接收入口须提供独立的同代次检查，领取及其它初始路径不得借用它授予执行权。
    return {'STATE_MISMATCH'}
end
local at, visible = now, nil
local currentAttempt = integer(p.Shard.attempt, true)
local currentToken = p.Shard.attemptToken and integer(p.Shard.attemptToken, false) or nil
local maximumAttempts, retryDelay, summaryLimit
if p.Starting == true then
    maximumAttempts = integer(p.StartMaxAttempts, false)
    retryDelay = integer(p.StartRetryDelay, false)
    summaryLimit = integer(p.StartSummaryLimit, false)
    if not maximumAttempts or maximumAttempts > 2147483647 or not retryDelay
            or not summaryLimit or summaryLimit > 16777216 or not currentAttempt
            or currentAttempt > maximumAttempts then
        return {'LIMIT'}
    end
end
local retried = (p.SeenState == 'RECEIVED' and currentAttempt and currentAttempt > 0)
        or (p.SeenState == 'RUNNING' and currentAttempt and currentAttempt > 1)
local capacityText = field(shard, 'capacityDeferredAt', 16)
local capacityAt = capacityText and integer(capacityText, false) or nil
local capacityFields = capacityText and 1 or 0
local wakeups = integer(p.Shard.readyWakeupCount, true)
-- 容量与Ready历史分别解释未持权分片的可见性，原始文本须与同次观察一致；历史计数不能替代当前消息、目标或租约门禁。
if capacityText and (p.Starting ~= true or p.SeenState ~= 'RECEIVED' or not capacityAt
        or capacityAt > now or capacityText ~= p.CapacityDeferredAt)
        or (not capacityText and p.CapacityDeferredAt and p.CapacityDeferredAt ~= '')
        or not wakeups or wakeups > 2147483647
        or (not capacityText and wakeups ~= 0 and not (p.Starting == true
            and (p.SeenState == 'RECEIVED' or (currentAttempt and currentAttempt > 0 and p.SeenState == 'RUNNING')))) then
    return {failure or 'STORAGE_MISMATCH'}
end
-- 只有扩展账包含两项批次摘要。原生账在同槽复验后仍逐态封闭其余字段数。
local planFields = nativeClaim and 0 or 2
local retryAt = nativeClaim and integer(p.Shard.retryNotBefore, false) or nil
if p.Shard.retryNotBefore and (not retryAt or not retried or p.SeenState ~= 'RECEIVED') then
    return {'STORAGE_MISMATCH'}
end
local expiredRetry, bareExpiry = false, false
if p.SeenState == 'AWAITING_RECEIPT' then
    visible = now + delay
    if fences[seq] or tonumber(receipt) ~= currentReceiptDeadline or readyScore or redis.call('HLEN', shard) ~= 26 + planFields then
        return {'STORAGE_MISMATCH'}
    end
elseif p.SeenState == 'RECEIVED' or p.Starting == true and p.SeenState == 'RUNNING' then
    at, visible = integer(p.ReceivedAt, false), integer(p.StartVisibleAt, false)
    -- 接收来源和原时刻始终保持；Ready唤醒与重试可推进可见时刻，不能伪造另一份接收历史。
    if not at or not visible or at < deliveredAt or at > now or at > maximum - delay
            or p.ReceivedBy ~= ARGV[4] or field(shard, 'receivedByExecutorId', 386) ~= p.ReceivedBy
            or field(shard, 'receivedAt', 16) ~= p.ReceivedAt or field(shard, 'startVisibleAt', 16) ~= p.StartVisibleAt
            or receipt then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if capacityAt and (capacityAt < at or visible < capacityAt) then
        return {'STORAGE_MISMATCH'}
    end
    if retried then
        if p.Starting ~= true then
            -- 已经执行过的接收只交给领取流程复验，重复通知不能改写旧接收历史。
            return {failure or 'STORAGE_MISMATCH'}
        end
        local previousStart = integer(p.StartedAt, false)
        local finished = (retryAt or priorVisible or visible) - (retryDelay or 0)
        local summary = redis.call('HEXISTS', shard, 'resultSummary') == 1
        local retry = summary and field(shard, 'resultCode', 5) == 'RETRY'
            and redis.call('HSTRLEN', shard, 'resultSummary') <= summaryLimit
        expiredRetry = p.SeenState == 'RECEIVED' and field(shard, 'errorType', 13) == 'LEASE_EXPIRED'
        bareExpiry = expiredRetry and not summary and redis.call('HEXISTS', shard, 'resultCode') == 0
        local fields = bareExpiry and 1 or (expiredRetry and 3 or 2)
        if retryAt then
            -- 原业务截止必须与同一次 RETRY 一致。容量等待仍有独立门禁，不能凭已到期的重试绕过。
            if not retry or expiredRetry or retryAt > visible or not previousStart or finished < previousStart
                    or (not capacityAt and wakeups == 0 and retryAt ~= visible) then
                return {'STORAGE_MISMATCH'}
            end
            fields = fields + 1
        end
        -- 容量等待可提前实际开始且随后清标记；重试只沿真实开始和本定义退避复验，不要求旧执行等待过初始接收延迟。
        if not currentToken or fences[seq] ~= currentToken
                or not previousStart or previousStart < at or previousStart > now
                or (capacityAt and (capacityAt < previousStart or currentAttempt >= maximumAttempts))
                or (not capacityAt and p.SeenState == 'RECEIVED'
                    and (finished < at or finished > now
                        or finished < previousStart or currentAttempt >= maximumAttempts))
                or (not bareExpiry and (not retry or expiredRetry and currentAttempt <= 1))
                or redis.call('HLEN', shard) ~= 33 + planFields + fields + capacityFields then
            return {failure or 'STORAGE_MISMATCH'}
        end
    elseif (p.SeenState == 'RECEIVED' and not capacityAt
            and ((wakeups == 0 and visible ~= at + delay) or (wakeups > 0 and visible <= at + delay)))
            or (p.SeenState == 'RUNNING' and visible < at) then
        return {'STORAGE_MISMATCH'}
    end
    if p.SeenState == 'RECEIVED' then
        if tonumber(readyScore) ~= visible
                or (not retried and (fences[seq] or currentAttempt ~= 0 or redis.call('HLEN', shard) ~= 29 + planFields + capacityFields))
                or (retried and (p.Shard.owner ~= '' or p.Shard.leaseUntil ~= '')) then
            return {'STORAGE_MISMATCH'}
        end
    elseif readyScore or not fences[seq] or (not retried and redis.call('HLEN', shard) ~= 33 + planFields) then
        return {'STORAGE_MISMATCH'}
    end
else
    return {'STATE_MISMATCH'}
end
-- 首代消息退出后，原运行租约只供持久观察或已持权者加载。新持有者须有完整到期重试并领取新 fence。
if not messagePresent and not (p.Starting == true and (expiredRetry
        or p.SeenState == 'RUNNING' and retried and not p.OpenLocalWindow)) then
    return {'STORAGE_MISMATCH'}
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
if p.Starting == true then
    local lease = integer(p.StartLease, false)
    if not lease or type(p.StartIntent) ~= 'string'
            or #p.StartIntent ~= 64 or not string.match(p.StartIntent, '^[0-9a-f]+$') then
        return {'CLOCK_MISMATCH'}
    end
    local initialSignal = nativeClaim and currentAttempt == 0 and not capacityAt and p.SeenState == 'RECEIVED'
    if initialSignal then
        -- 原生首投的 RECEIVED 已可领取。通过原消息、原接收和 Ready 配对检查后，后续唤醒不能反复推迟本次首次领取。
        visible = math.min(now, visible)
    elseif retryAt and not capacityAt then
        -- 真实 Ready 分数和计数已复验，重复通知只改变下次唤醒。原业务截止前仍拒绝授予执行权。
        visible = retryAt
    elseif readyAdvanced then
        return {'STALE_READY', nowText, visibleText}
    end
    if visible > now then
        return {'NOT_DUE'}
    end
    local startedAt, leaseUntil = now, nil
    local code = 'STARTED'
    local nextAttempt, nextToken = currentAttempt, currentToken
    if p.SeenState == 'RUNNING' then
        startedAt = integer(p.StartedAt, false)
        leaseUntil = integer(p.Shard.leaseUntil, false)
        if not startedAt or startedAt < visible or startedAt > now or startedAt > maximum - lease
                or not leaseUntil or leaseUntil < startedAt + lease or leaseUntil - now > lease
                or not currentAttempt or currentAttempt <= 0 or not currentToken or fences[seq] ~= currentToken
                or p.Shard.owner ~= ARGV[4] or tonumber(leaseScore) ~= leaseUntil then
            return {'STORAGE_MISMATCH'}
        end
        -- 只观察当前已持久截止，采用本身不续期；过期不ACK、不改索引，也不能复活旧token。
        if leaseUntil <= now then
            return {'LEASE_EXPIRED'}
        end
        code = 'ADOPTED'
    else
        -- 只有新attempt领取需要建立新截止；采用原租约不重算期限，仍可在共同整数上界前保持原事实。
        if now > maximum - lease then
            return {'CLOCK_MISMATCH'}
        end
        -- 先证明递增仍可精确表示；fence发布后任何异常只能保留未知责任，不能靠回滚掩盖半完成。
        if currentAttempt >= 2147483647 or currentAttempt >= maximumAttempts then
            return {'LIMIT'}
        end
        if currentToken and currentToken >= maximum then
            return {'FENCING_REGRESSION'}
        end
        nextAttempt, nextToken = currentAttempt + 1, (currentToken or 0) + 1
        leaseUntil = now + lease
    end
    local attemptText, tokenText = string.format('%.0f', nextAttempt), string.format('%.0f', nextToken)
    for _, key in ipairs({root, shard, receipts, ready, KEYS[6], KEYS[8], KEYS[9], KEYS[10]}) do
        local ttl = redis.call('PTTL', key)
        if ttl ~= -1 and ttl ~= -2 and ttl <= math.max(wait, leaseUntil) - now then
            return {'RETENTION_LIMIT'}
        end
    end
    -- 零ID不可能成为Stream消息，用空范围有界确认固定组存在，避免读取任意消费者名或全组列表。
    local pending = redis.pcall('XPENDING', KEYS[6], 'redis-job-fanout', '0-0', '0-0', 1)
    -- 部分服务端在pcall错误文本保留RESP错误前缀，接受精确NOGROUP类别而不吞掉其它错误。
    local missing = type(pending) == 'table' and type(pending.err) == 'string'
            and (string.sub(pending.err, 1, 8) == 'NOGROUP '
                or string.sub(pending.err, 1, 9) == '-NOGROUP ')
    if type(pending) ~= 'table' or (pending.err and not missing) then
        return {'STORAGE_MISMATCH'}
    end
    -- 已有执行历史不能重建丢失的消费组；否则重试会把损坏的消息责任当作首次初始化掩盖。
    if (code == 'ADOPTED' or currentAttempt > 0) and missing then
        return {'STORAGE_MISMATCH'}
    end
    if p.Loading == true then
        -- 载荷只读加载复验全部当前事实后立即返回，不能确认PEL、建立组或改变任何持久责任。
        if code ~= 'ADOPTED' then
            return {'NOT_RUNNING'}
        end
        return {code, attemptText, tokenText, nowText, string.format('%.0f', leaseUntil), string.format('%.0f', startedAt)}
    end
    if code == 'STARTED' then
        -- 首次领取先建立自己的固定组再发布fence。已执行过的分片须沿用原组。
        if missing then
            redis.call('XGROUP', 'CREATE', KEYS[6], 'redis-job-fanout', '0-0')
        end
        -- 当前执行槽和全部权威已经成立，清除容量归因后才发布新fence；普通Ready计数保留真实唤醒历史，只有容量归因的计数按原合同归零。
        if capacityText then
            redis.call('HDEL', shard, 'capacityDeferredAt')
        end
        if expiredRetry then
            -- 新执行权成立后旧超时归因已经解除；空结果的重试历史不生成业务摘要，避免超出本节点的配置预算。
            redis.call('HDEL', shard, 'errorType')
            if bareExpiry then
                redis.call('HSET', shard, 'resultCode', 'RETRY', 'resultSummary', '')
            end
        end
        if retryAt then
            -- 执行记录只保留实际生效的截止，不能把下一次唤醒误作本次开始的下限。
            redis.call('HDEL', shard, 'retryNotBefore')
        end
        if initialSignal or retryAt then
            -- 执行中和终态均须满足接收时间不晚于可见时间、可见时间不晚于开始时间。
            redis.call('HSET', shard, 'startVisibleAt', string.format('%.0f', visible))
        end
        redis.call('HSET', root, 'fence:' .. ARGV[2], tokenText)
        redis.call('HSET', shard, 'state', 'RUNNING', 'attempt', attemptText, 'attemptToken', tokenText,
            'owner', ARGV[4], 'startedAt', nowText, 'leaseUntil', string.format('%.0f', leaseUntil),
            'readyWakeupCount', capacityText and '0' or p.Shard.readyWakeupCount)
        redis.call('ZADD', KEYS[10], leaseUntil, member)
        redis.call('ZREM', ready, member)
    end
    if messagePresent then
        -- 只有正文已核实的原消息才确认自有PEL，避免借原生历史触及缺少正文的共享消息责任。
        redis.call('XACK', KEYS[6], 'redis-job-fanout', p.Shard.inboxMessageId)
    end
    return {code, attemptText, tokenText, nowText, string.format('%.0f', leaseUntil), string.format('%.0f', startedAt)}
end
if p.SeenState == 'RECEIVED' then
    return {'ADOPTED', nowText, atText, visibleText}
end
-- 首写之后任何异常均保留未知责任；先持久完整接收，再撤receipt、建立ready，最后才开放回执信号。
redis.call('HSET', shard, 'state', 'RECEIVED', 'receivedByExecutorId', ARGV[4],
    'receivedAt', atText, 'startVisibleAt', visibleText)
redis.call('ZREM', receipts, member)
redis.call('ZADD', ready, visibleText, member)
redis.call(ARGV[7], KEYS[5], ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[5] .. '|RECEIVED')
return {'OK', nowText, atText, visibleText}
