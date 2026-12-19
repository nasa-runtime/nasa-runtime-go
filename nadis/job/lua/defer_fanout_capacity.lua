-- 业务作用：仅为原目标的未持权RECEIVED分片延后可见性，保留连续容量等待及原assignment。
-- KEYS保留原shard、ready、root，追加leases、receipts、watch、completion及gc；ARGV前八项保持CONTINUE合同，其后为冻结身份与有界门禁。
-- 改派代次额外携带当前物理接收的消息ID，由当前接收和索引证明容量责任。
-- 返回原DEFERRED、CAPACITY_EXHAUSTED及封闭拒绝；不授予执行权、不读取业务正文或重建收件消息。
if #KEYS ~= 8 or (#ARGV ~= 29 and #ARGV ~= 30) then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local failure

-- field 业务作用：在读取之前限制固定控制字段字节数，业务正文和任意字段名不进入容量延后工作量。
-- 参数说明：
-- - key：已核对类型的固定HASH。
-- - name：明确控制字段。
-- - limit：该控制字段的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取大正文或继续写入。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：只让共同精确规范整数参与身份、时刻与fence裁决，空值或科学记数不能变成权威。
-- 参数说明：
-- - text：最多十六字节的规范十进制文本。
-- - zero：该业务字段是否允许零值。
-- 返回：合法精确值；其它材料返回nil，不截断、补值或改写状态。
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

-- component 业务作用：兼容服务端原生TIME文本或数值，拒绝负值、小数、越界及超量解析。
-- 参数说明：
-- - value：本次TIME的秒或微秒组件。
-- - limit：文本字节上限。
-- - padded：微秒允许原生前导零。
-- 返回：非负整数；非法组件返回nil，不以本地时间替代。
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


-- hexadecimal 业务作用：限定原身份与动作摘要的规范字节形状，损坏控制不能借字段数进入容量提交。
-- 参数说明：
-- - text：已按固定上限读取的控制文本。
-- - size：协议规定的完整十六进制长度。
-- 返回：仅规范小写hex为true，不改写或推导新的控制身份。
local function hexadecimal(text, size)
    return type(text) == 'string' and #text == size and string.match(text, '^[0-9a-f]+$') ~= nil
end

-- present 业务作用：封闭状态对应的必需字段集合，未知字段不能抵消缺失控制而取得容量延后权。
-- 参数说明：
-- - key：已核对类型的原HASH。
-- - names：当前状态必须保留的固定字段列表。
-- 返回：全部存在为true；不读取业务正文或枚举任意字段名。
local function present(key, names)
    for _, name in ipairs(names) do
        if redis.call('HEXISTS', key, name) ~= 1 then
            return false
        end
    end
    return true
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

local shard, ready, root, leases, receipts, watch, completion, gc = unpack(KEYS)
local total, seq = integer(ARGV[21], false), integer(ARGV[2], true)
local delay, window, maxWakeups = integer(ARGV[5], false), integer(ARGV[6], false), integer(ARGV[7], true)
local attempt, count = integer(ARGV[18], true), integer(ARGV[17], false)
local epoch = integer(ARGV[4], true)
local maxWait, batch, maxPayload = integer(ARGV[24], false), integer(ARGV[25], false), integer(ARGV[26], false)
local rootAttempt = integer(ARGV[27], false)
local maxAttempts, retryDelay = integer(ARGV[28], false), integer(ARGV[29], false)
if not total or total > 1024 or not seq or seq >= total or not delay or not window
        or not maxWakeups or maxWakeups > 2147483647 or ARGV[8] ~= 'CONTINUE'
        or not epoch or not count or count > 2147483647 or count - 1 > epoch
        or #ARGV ~= (epoch > 0 and 30 or 29) or (epoch > 0 and not streamId(ARGV[30]))
        or not attempt or attempt > 2147483647
        or not maxWait or not batch or batch > 1024 or not maxPayload or maxPayload > 16777216
        or not rootAttempt or rootAttempt > 2147483647
        or not maxAttempts or maxAttempts > 2147483647 or attempt >= maxAttempts or not retryDelay then
    return {'LIMIT'}
end
-- 就绪和看门索引必须已经存在；容量压力不能为部分接收或根提交补造恢复入口。
local types = {'hash', 'zset', 'hash', 'zset', 'zset', 'zset', 'stream', 'zset'}
for index, expected in ipairs(types) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= expected and not ((index == 4 or index == 5 or index == 8) and actual == 'none') then
        return {'STORAGE_MISMATCH'}
    end
end
if field(shard, 'state', 32) ~= 'RECEIVED' or field(root, 'state', 32) ~= 'COMMITTED' then
    return {failure or 'STALE'}
end
-- 目标或进程已替换时，旧容量请求不能调整新assignment的可见性。
if field(shard, 'targetNodeIdentity', #ARGV[3]) ~= ARGV[3]
        or field(shard, 'targetStartupId', #ARGV[20]) ~= ARGV[20]
        or field(shard, 'assignmentEpoch', 16) ~= ARGV[4] then
    return {failure or 'STALE_ASSIGNMENT'}
end
local pairs = {{'fanoutId', 1}, {'seq', 2}, {'rootRunId', 11}, {'snapshotId', 12},
    {'workerName', 13}, {'contractRevision', 14}, {'schemaId', 15}, {'wireCodec', 16},
    {'assignmentCount', 17}, {'attempt', 18}, {'executionKey', 22}, {'shardTotal', 21}}
for _, pair in ipairs(pairs) do
    if field(shard, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
local protocol = integer(field(shard, 'protocolVersion', 16), false)
if not protocol or protocol > tonumber(ARGV[10])
        or field(shard, 'schedulerQualifier', #ARGV[9]) ~= ARGV[9]
        or field(shard, 'shardIndex', 16) ~= ARGV[2]
        or ARGV[22] ~= ARGV[9] .. ':' .. ARGV[23] .. ':' .. ARGV[1] .. ':' .. ARGV[2]
        or field(root, 'rootAttempt', 16) ~= ARGV[27] then
    return {failure or 'IDENTITY_MISMATCH'}
end
local rootPairs = {{'fanoutId', 1}, {'rootRunId', 11}, {'snapshotId', 12}, {'workerName', 13},
    {'contractRevision', 14}, {'schemaId', 15}, {'wireCodec', 16}, {'shardTotal', 21}, {'schedulerQualifier', 9}}
for _, pair in ipairs(rootPairs) do
    if field(root, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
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
if now <= 0 or now > maximum or now % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local committed = integer(field(root, 'committedAt', 16), false)
local created = integer(field(root, 'createdAt', 16), false)
local nativeClaim = false
local createTimeout = integer(field(root, 'createTimeoutMs', 16), false)
local createDeadline = integer(field(root, 'createDeadlineAt', 16), false)
local cursor = integer(field(root, 'deliveryCursor', 16), false)
local nextWatch = integer(field(root, 'nextWatchAt', 16), false)
if not committed or not created or (not nativeClaim and not createTimeout) or not createDeadline or createDeadline <= created
        or (not nativeClaim and createDeadline - created > createTimeout) or created > committed or committed >= createDeadline
        or committed > now or committed > maximum - maxWait
        or not cursor or cursor <= seq or cursor > total or (cursor ~= total and cursor % batch ~= 0)
        or not nextWatch or nextWatch < committed
        or integer(field(root, 'createdShardCount', 16), false) ~= total
        or (not nativeClaim and field(root, 'commitPreparedAt', 16) ~= field(root, 'committedAt', 16))
        or tonumber(redis.call('ZSCORE', watch, ARGV[1])) ~= nextWatch then
    return {failure or 'STORAGE_MISMATCH'}
end
local wait = committed + maxWait
-- 原根等待窗口已经耗尽时只允许既有恢复流程收敛，容量请求不能延长该权威。
if now >= wait then
    return {'DEADLINE_EXPIRED'}
end
local policy = field(root, 'failurePolicy', 32)
local timeout = integer(field(root, 'fanoutReceiptTimeoutMs', 16), false)
local receiptRetries = integer(field(root, 'fanoutReceiptMaxRetries', 16), true)
local delivered, originalDeadline
if nativeClaim then
    -- 原生首投没有扩展批次摘要。完整首投和提交事件已在本次同槽复验，当前截止还须符合原超时窗口。
    local current = integer(field(shard, 'receiptDeadlineAt', 16), false)
    if nativeClaim.root ~= root or nativeClaim.keys[5 + 2 * seq] ~= shard or not current or not timeout
            or current - timeout < committed or current - timeout > now or not receiptRetries
            or redis.call('ZSCORE', gc, ARGV[1]) or redis.call('HEXISTS', shard, 'shardPlanDigest') ~= 0
            or redis.call('HEXISTS', shard, 'shardBatchDigest') ~= 0 or failure then
        return {failure or 'STORAGE_MISMATCH'}
    end
    delivered, originalDeadline = committed, current
else
    local rootFields = {'fanoutId', 'rootRunId', 'rootAttempt', 'snapshotId', 'snapshotPayload', 'workerName',
        'contractRevision', 'schemaId', 'wireCodec', 'shardTotal', 'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries',
        'failurePolicy', 'createTimeoutMs', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier',
        'beginIntentDigest', 'rootPrepareIntentDigest', 'state', 'createdAt', 'createDeadlineAt', 'nextWatchAt',
        'createdShardCount', 'deliveryCursor', 'successCount', 'failedCount', 'deadCount', 'skippedCount',
        'cancelledCount', 'shardPlanDigest', 'shardPlanBatchSize', 'shardPlanBatchCount', 'shardPlanPayloadBytes',
        'commitIntentDigest', 'commitPreparedAt', 'committedAt', 'commitEventId',
        'deliveryRootProof', 'deliveryRootProofDigest', 'deliveryPlanIntentDigest'}
    local batches = math.floor((total - 1) / batch) + 1
    local published = math.floor((cursor - 1) / batch) + 1
    local planDigest = field(root, 'shardPlanDigest', 64)
    local payloadBytes = integer(field(root, 'shardPlanPayloadBytes', 16), true)
    local rootShard = integer(field(root, 'rootScheduleShard', 16), true)
    local rootName = field(root, 'rootJobName', 128)
    if not present(root, rootFields) or not hexadecimal(planDigest, 64)
            or field(root, 'shardPlanBatchSize', 16) ~= ARGV[25]
            or integer(field(root, 'shardPlanBatchCount', 16), false) ~= batches
            or not timeout or not receiptRetries or receiptRetries > 2147483647
            or not payloadBytes or payloadBytes > 2147483647 or not rootShard or rootShard > 2147483647
            or not rootName or not string.match(rootName, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or (policy ~= 'REASSIGN_ON_FAILURE' and policy ~= 'STRICT_SNAPSHOT' and policy ~= 'BEST_EFFORT')
            or not hexadecimal(field(root, 'beginIntentDigest', 64), 64)
            or not hexadecimal(field(root, 'rootPrepareIntentDigest', 64), 64)
            or not hexadecimal(field(root, 'commitIntentDigest', 64), 64)
            or not hexadecimal(field(root, 'deliveryRootProofDigest', 64), 64)
            or not hexadecimal(field(root, 'deliveryPlanIntentDigest', 64), 64)
            or redis.call('HSTRLEN', root, 'deliveryRootProof') == 0
            or redis.call('HSTRLEN', root, 'deliveryRootProof') > 16384
            or redis.call('HSTRLEN', root, 'snapshotPayload') == 0
            or redis.call('HSTRLEN', root, 'snapshotPayload') > 4194304
            or redis.call('HEXISTS', root, 'deliveryPendingIndex') ~= 0
            or redis.call('HEXISTS', root, 'deliveryPendingDigest') ~= 0 then
        return {failure or 'INCOMPLETE'}
    end
    local fences = 0
    -- 只枚举有界根控制，不读取兄弟业务记录；字段数不能让未知字段抵消缺失的创建、投递或fence材料。
    for position = 0, total - 1 do
        local value = field(root, 'fence:' .. tostring(position), 16)
        if value then
            if not integer(value, false) or position >= cursor then
                return {failure or 'FENCING_REGRESSION'}
            end
            fences = fences + 1
        end
    end
    for index = 0, batches - 1 do
        if not hexadecimal(field(root, 'shardBatch:' .. tostring(index), 64), 64) then
            return {failure or 'INCOMPLETE'}
        end
        if index < published then
            local size = redis.call('HSTRLEN', root, 'deliveryBatch:' .. tostring(index))
            if size == 0 or size > 131072 then
                return {'INCOMPLETE'}
            end
        end
    end
    local capabilityText = field(root, 'capabilityCursor', 16)
    local capability = integer(capabilityText or '0', true)
    -- 原能力轮询的位置可以独立推进，容量动作仍须拥有自己的真实尝试证据。
    if not capability or capability > total
            or redis.call('HLEN', root) ~= #rootFields + batches + published + fences + (capabilityText and 1 or 0) then
        return {'INCOMPLETE'}
    end
    local terminal = 0
    for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
        local value = integer(field(root, name, 16), true)
        if not value or value > total then
            return {failure or 'STORAGE_MISMATCH'}
        end
        terminal = terminal + value
    end
    if terminal >= total or redis.call('ZSCORE', gc, ARGV[1]) then
        return {'STORAGE_MISMATCH'}
    end
    local commitId = field(root, 'commitEventId', 41)
    if not streamId(commitId) then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local entries = redis.call('XRANGE', completion, commitId, commitId, 'COUNT', 1)
    local event = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[11],
        'commitIntentDigest', field(root, 'commitIntentDigest', 64), 'shardPlanDigest', planDigest}
    if #entries ~= 1 or entries[1][1] ~= commitId or #entries[1][2] ~= #event then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(event) do
        if entries[1][2][index] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    local batchIndex = math.floor(seq / batch)
    local marker = field(root, 'deliveryBatch:' .. tostring(batchIndex), 131072)
    local ok, ledger = pcall(cjson.decode, marker or '')
    if not ok or type(ledger) ~= 'table' or #ledger ~= 5 or not hexadecimal(ledger[1], 64)
            or type(ledger[5]) ~= 'table' or cjson.encode(ledger) ~= marker then
        return {failure or 'INTENT_MISMATCH'}
    end
    delivered = integer(ledger[2], false)
    originalDeadline = integer(ledger[3], false)
    local finish = integer(ledger[4], false)
    local begin = batchIndex * batch
    if not delivered or delivered < committed or delivered > now or delivered > maximum - timeout
            or originalDeadline ~= delivered + timeout or finish ~= math.min(begin + batch, total)
            or finish > cursor or #ledger[5] ~= finish - begin then
        return {'INTENT_MISMATCH'}
    end
    for _, id in ipairs(ledger[5]) do
        if not streamId(id) then
            return {'INTENT_MISMATCH'}
        end
    end
    if epoch == 0 and field(shard, 'inboxMessageId', 41) ~= ledger[5][seq - begin + 1] then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if field(shard, 'shardPlanDigest', 64) ~= planDigest
            or field(shard, 'shardBatchDigest', 64) ~= field(root, 'shardBatch:' .. tostring(batchIndex), 64) then
        return {failure or 'STORAGE_MISMATCH'}
    end
end
local fields = {'fanoutId', 'rootRunId', 'schedulerQualifier', 'protocolVersion', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardIndex', 'shardTotal', 'seq',
    'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId',
    'parameterPayload', 'state', 'attempt', 'assignmentEpoch', 'assignmentCount', 'receiptRetryCount',
    'readyWakeupCount', 'inboxMessageId', 'receiptDeadlineAt',
    'receivedByExecutorId', 'receivedAt', 'startVisibleAt'}
local capacityText = field(shard, 'capacityDeferredAt', 16)
local capacity = capacityText and integer(capacityText, false) or nil
local received = integer(field(shard, 'receivedAt', 16), false)
local visible = integer(field(shard, 'startVisibleAt', 16), false)
local member = ARGV[1] .. ':' .. ARGV[2]
local fence = field(root, 'fence:' .. ARGV[2], 16)
local readyScore = redis.call('ZSCORE', ready, member)
local leaseScore = redis.call('ZSCORE', leases, member)
local receiptScore = redis.call('ZSCORE', receipts, member)
if not nativeClaim then
    fields[#fields + 1] = 'shardPlanDigest'
    fields[#fields + 1] = 'shardBatchDigest'
end
if nativeClaim and redis.call('HEXISTS', shard, 'retryNotBefore') == 1 then
    local retryAt = integer(field(shard, 'retryNotBefore', 16), false)
    if not retryAt or not visible or retryAt > visible or not attempt or attempt < 1 or field(shard, 'resultCode', 5) ~= 'RETRY' then
        return {failure or 'STORAGE_MISMATCH'}
    end
    fields[#fields + 1] = 'retryNotBefore'
end
if not present(shard, fields)
        or redis.call('HSTRLEN', shard, 'parameterPayload') > math.floor((maxPayload + 2) / 3) * 4 then
    return {failure or 'STORAGE_MISMATCH'}
end
if epoch > 0 then
    -- 正代次沿当前回执和 Ready 延后。首投账只证明同一物理序号，不能替代本代次的消息或旧 token。
    if field(shard, 'inboxMessageId', 41) ~= ARGV[30] then
        return {failure or 'STALE_ASSIGNMENT'}
    end
    if (field(shard, 'attemptToken', 16) or '') ~= ARGV[19] then
        return {failure or 'FENCING_REGRESSION'}
    end
    if not reassignedHandoff(shard, policy, epoch, integer(fence, false), now, delivered, timeout, receiptRetries,
            receiptScore, readyScore, leaseScore, delay, nil, 'RECEIVED') then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local started = integer(field(shard, 'startedAt', 16), false)
    if ARGV[19] ~= '' and not capacity and (not started or visible - started < retryDelay) then
        return {failure or 'STORAGE_MISMATCH'}
    end
else
    local wakeups = integer(field(shard, 'readyWakeupCount', 16), true)
    local receiptCount = integer(field(shard, 'receiptRetryCount', 16), true)
    local currentReceiptDeadline = integer(field(shard, 'receiptDeadlineAt', 16), false)
    local origin = field(shard, 'originExecutorId', 386)
    local historySize, historyValid = 0, true
    if attempt > 0 then
        local summary = redis.call('HEXISTS', shard, 'resultSummary') == 1
        local retry = summary and field(shard, 'resultCode', 5) == 'RETRY'
            and redis.call('HSTRLEN', shard, 'resultSummary') <= 16777216
        local expired = field(shard, 'errorType', 13) == 'LEASE_EXPIRED'
        local bareExpiry = expired and not summary and redis.call('HEXISTS', shard, 'resultCode') == 0
        historySize = 4 + (bareExpiry and 1 or (expired and 3 or 2))
        historyValid = bareExpiry or retry and (not expired or attempt > 1)
    end
    -- 容量等待只能延后启动，原消息的回执重发历史必须完整保留且仍受根冻结策略约束。
    if redis.call('HLEN', shard) ~= #fields + historySize + (capacityText and 1 or 0)
            or not received or received < delivered or received > now or not visible or visible < received
            or not wakeups or wakeups > 2147483647
            or (capacityText and (not capacity or capacity < received or capacity > now or visible < capacity))
            or field(shard, 'receivedByExecutorId', #ARGV[3] + #ARGV[20] + 1) ~= ARGV[3] .. ':' .. ARGV[20]
            or not integer(field(shard, 'targetHeartbeatRevision', 16), false)
            or not origin or not string.match(origin, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or not receiptCount or receiptCount > 2147483647 or not currentReceiptDeadline
            or (policy ~= 'STRICT_SNAPSHOT' and receiptCount > receiptRetries)
            or (receiptCount == 0 and currentReceiptDeadline ~= originalDeadline)
            or (not nativeClaim and receiptCount > 0 and currentReceiptDeadline <= originalDeadline)
            or tonumber(readyScore) ~= visible or leaseScore or receiptScore then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if attempt == 0 then
        -- 普通Ready唤醒已推进原可见点，容量操作仍须先核完整历史，再独立建立自己的等待起点并重设计数。
        if fence or ARGV[19] ~= '' or (not capacity and (received > maximum - delay
                or (wakeups == 0 and visible ~= received + delay)
                or (wakeups > 0 and visible <= received + delay))) then
            return {'FENCING_REGRESSION'}
        end
    else
        local historyFields = {'attemptToken', 'owner', 'startedAt', 'leaseUntil'}
        local token = integer(ARGV[19], false)
        local started = integer(field(shard, 'startedAt', 16), false)
        -- 旧业务重试或过期撤权只提供已发生的执行历史，容量等待仍须核对原 token 和空租约。
        if not present(shard, historyFields) or not token or fence ~= ARGV[19]
                or field(shard, 'attemptToken', 16) ~= ARGV[19] then
            return {failure or 'FENCING_REGRESSION'}
        end
        if not started or started < received or started > now or started >= visible
                or (capacity and capacity < started)
                or (not capacity and (started > maximum - retryDelay or visible < started + retryDelay))
                or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 0) ~= ''
                or not historyValid then
            return {failure or 'STORAGE_MISMATCH'}
        end
    end
end
if failure then
    return {failure}
end
local first = capacity or now
local elapsed = now - first
local exhausted = elapsed >= window
local nextVisible = now
-- 所有时刻加法和保留期先于首写，不能写下容量起点后才发现后续可见性无法精确发布。
if not exhausted and now > maximum - delay then
    return {'CLOCK_MISMATCH'}
end
if not exhausted then
    nextVisible = now + delay
end
local horizon = math.max(wait, visible, nextVisible)
for _, key in ipairs(KEYS) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl ~= -2 and ttl <= horizon - now then
        return {'RETENTION_LIMIT'}
    end
end
-- 完整门禁成立后才建立首段起点；CONTINUE不会把超窗等待重开为新的容量窗口。
if not capacity then
    redis.call('HSET', shard, 'capacityDeferredAt', string.format('%.0f', first))
end
if exhausted then
    if policy ~= 'STRICT_SNAPSHOT' then
        -- 非严格超窗只达到容量裁决阈值，不修改目标、状态或增加失联证据。
        redis.call('HSET', shard, 'startVisibleAt', string.format('%.0f', now), 'readyWakeupCount', ARGV[7])
        redis.call('ZADD', ready, now, member)
    end
    return {'CAPACITY_EXHAUSTED', string.format('%.0f', first), string.format('%.0f', elapsed)}
end
redis.call('HSET', shard, 'startVisibleAt', string.format('%.0f', nextVisible), 'readyWakeupCount', '0')
redis.call('ZADD', ready, nextVisible, member)
return {'DEFERRED', string.format('%.0f', nextVisible)}
