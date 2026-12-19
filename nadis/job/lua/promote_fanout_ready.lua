-- 业务作用：复验未持权分片的Ready，重新唤醒当前目标，或处置容量耗尽后的等待与改派。
-- KEYS[1..3]：原shard、ready、notify；后续为root、receipts、leases、watch、completion、gc和inbox。
-- ARGV[1..8]：原唤醒参数；后续为当前根和分片合同、原消息定位、观察计数、时刻与保留门禁。
-- ARGV[40] 可选 REOPEN、FAILURE、CAPACITY 或 CAPACITY_TARGET_LOST，改派追加候选、配额与登记窗口。
-- SKIP 与 SKIP_CAPACITY_TARGET_LOST 按 BEST_EFFORT 结束普通启动超时或容量失联；失联还携带登记时刻与时钟预算。
-- 返回：原正常唤醒、等待或耗尽结果，或已知拒绝。陈旧索引清理属于持久写，不能重放未知结果。
local reopenCapacity = #ARGV == 40 and ARGV[40] == 'REOPEN'
local targetLost = #ARGV == 49 and ARGV[40] == 'CAPACITY_TARGET_LOST'
local readyFailure = #ARGV == 49 and ARGV[40] == 'FAILURE'
local reassignReady = readyFailure or targetLost or (#ARGV == 49 and ARGV[40] == 'CAPACITY')
local capacitySkip = #ARGV == 45 and ARGV[40] == 'SKIP_CAPACITY_TARGET_LOST'
local readySkip = capacitySkip or (#ARGV == 42 and ARGV[40] == 'SKIP')
if not readySkip and (#KEYS ~= 10 or (#ARGV ~= 39 and not reopenCapacity and not reassignReady)) then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local failure

-- field 业务作用：在读取之前限制固定控制字段字节数，业务正文和任意字段名不进入Ready唤醒工作量。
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


-- hexadecimal 业务作用：限定原身份与动作摘要的规范字节形状，损坏控制不能借字段数进入Ready提交。
-- 参数说明：
-- - text：已按固定上限读取的控制文本。
-- - size：协议规定的完整十六进制长度。
-- 返回：仅规范小写hex为true，不改写或推导新的控制身份。
local function hexadecimal(text, size)
    return type(text) == 'string' and #text == size and string.match(text, '^[0-9a-f]+$') ~= nil
end

-- present 业务作用：封闭状态对应的必需字段集合，未知字段不能抵消缺失控制而取得Ready唤醒权。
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


local shard, ready, channel, root, receipts, leases, watch, completion, gc, inbox = unpack(KEYS)
local total, seq = integer(ARGV[21], false), integer(ARGV[2], true)
local maxWakeups, baseDelay, maxDelay = integer(ARGV[4], true), integer(ARGV[5], false), integer(ARGV[8], false)
local maxWait, batch, maxPayload = integer(ARGV[27], false), integer(ARGV[28], false), integer(ARGV[29], false)
local rootAttempt = integer(ARGV[13], false)
local oldReceiptCount, oldDeadline = integer(ARGV[30], true), integer(ARGV[31], false)
local oldAttempt, oldCount, oldVisible = integer(ARGV[32], true), integer(ARGV[34], true), integer(ARGV[35], false)
local maxSummary = integer(ARGV[39], false)
local requestedEpoch, assignments = integer(ARGV[3], true), integer(ARGV[25], false)
local reassigned = requestedEpoch and requestedEpoch > 0
if not total or total > 1024 or not seq or seq >= total or not requestedEpoch or not assignments
        or assignments > 2147483647 or assignments - 1 > requestedEpoch
        or (reassigned and ARGV[7] == 'STRICT_SNAPSHOT')
        or (readySkip and (ARGV[7] ~= 'BEST_EFFORT' or #KEYS ~= 10 + total))
        or not maxWakeups or maxWakeups > 2147483647 or not baseDelay or not maxDelay or baseDelay > maxDelay
        or not maxWait or not batch or batch > 1024 or not maxPayload or maxPayload > 16777216
        or not rootAttempt or rootAttempt > 2147483647 or not oldCount or oldCount > 2147483647 or not oldDeadline
        or not oldReceiptCount or oldReceiptCount > 2147483647 or not oldAttempt or oldAttempt > 2147483647
        or not oldVisible or not maxSummary or maxSummary > 16777216
        or (oldAttempt == 0 and ARGV[33] ~= '')
        or (oldAttempt > 0 and not (reassigned and ARGV[33] == '') and not integer(ARGV[33], false))
        or (ARGV[6] ~= 'PUBLISH' and ARGV[6] ~= 'SPUBLISH')
        or (ARGV[7] ~= 'BEST_EFFORT' and ARGV[7] ~= 'REASSIGN_ON_FAILURE' and ARGV[7] ~= 'STRICT_SNAPSHOT') then
    return {'LIMIT'}
end
local types = {'hash', 'zset', false, 'hash', 'zset', 'zset', 'zset', 'stream', 'zset', 'stream'}
for index = 1, #KEYS do
    if types[index] then
        local kind = redis.call('TYPE', KEYS[index]).ok
        local optional = index == 2 or index == 5 or index == 6 or index == 9 or index == 10
        if kind ~= types[index] and not (optional and kind == 'none') then
            return {'STORAGE_MISMATCH'}
        end
    end
end
local rootState = field(root, 'state', 32)
-- 已关闭根只交给原取消或收敛路径，不能以清理陈旧Ready的名义继续对另一根发布。
if rootState ~= 'COMMITTED' and rootState ~= 'WAITING_CHILDREN' then
    return {failure or 'ROOT_CLOSED'}
end
local rootPairs = {{'fanoutId', 1}, {'rootRunId', 12}, {'rootAttempt', 13}, {'rootJobName', 14},
    {'rootScheduleShard', 15}, {'snapshotId', 16}, {'workerName', 17}, {'contractRevision', 18},
    {'schemaId', 19}, {'wireCodec', 20}, {'shardTotal', 21}, {'schedulerQualifier', 9}}
for _, pair in ipairs(rootPairs) do
    if field(root, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
-- 目标进程或assignment变化代表新的当前责任，旧请求不能删除其索引或发布旧通知。
local currentTarget = field(shard, 'targetNodeIdentity', 257)
local currentStartup = field(shard, 'targetStartupId', 128)
local currentEpochText = field(shard, 'assignmentEpoch', 16)
local currentEpoch = integer(currentEpochText, true)
-- 当前合法身份按协议上限读取，不能因新进程比旧文本更长而误判超量；污染字段也不能借陈旧结局隐藏。
if not currentTarget or not string.match(currentTarget, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
        or not currentStartup or not string.match(currentStartup, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
        or not currentEpoch then
    return {failure or 'STORAGE_MISMATCH'}
end
if currentTarget ~= ARGV[23] or currentStartup ~= ARGV[24] or currentEpochText ~= ARGV[3] then
    return {failure or 'STALE_ASSIGNMENT'}
end
local state = field(shard, 'state', 32)
-- 能力等待、已领取及跳过都退出原 Ready 责任，旧耗尽裁决须在比较消息前识别后继状态。
if (reassignReady or readySkip) and state ~= 'RECEIVED' then
    return {failure or 'STALE_OBSERVATION'}
end
local shardPairs = {{'fanoutId', 1}, {'seq', 2}, {'rootRunId', 12}, {'snapshotId', 16},
    {'workerName', 17}, {'contractRevision', 18}, {'schemaId', 19}, {'wireCodec', 20},
    {'shardIndex', 2}, {'shardTotal', 21}, {'executionKey', 22}, {'schedulerQualifier', 9},
    {'protocolVersion', 10}, {'assignmentCount', 25}, {'inboxMessageId', 26}}
for _, pair in ipairs(shardPairs) do
    if field(shard, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
if ARGV[22] ~= ARGV[9] .. ':' .. ARGV[11] .. ':' .. ARGV[1] .. ':' .. ARGV[2]
        or not streamId(ARGV[26]) then
    return {'IDENTITY_MISMATCH'}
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
-- 原根等待窗口已经耗尽时只允许既有恢复流程收敛，Ready请求不能延长该权威。
if now >= wait then
    return {'DEADLINE_EXPIRED'}
end
local policy = field(root, 'failurePolicy', 32)
local timeout = integer(field(root, 'fanoutReceiptTimeoutMs', 16), false)
local receiptRetries = integer(field(root, 'fanoutReceiptMaxRetries', 16), true)
if policy ~= ARGV[7] then
    return {'IDENTITY_MISMATCH'}
end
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
            or field(root, 'shardPlanBatchSize', 16) ~= ARGV[28]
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
    -- 独立能力轮询不提供本次唤醒权，规范游标不能冲销缺失的原投递或执行证据。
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
    local event = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[1], 'rootRunId', ARGV[12],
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
    -- 正代次仍沿本物理位置的首投账复验原计划，当前消息另按目标和代次复验。
    if (not reassigned and ledger[5][seq - begin + 1] ~= ARGV[26])
            or field(shard, 'shardPlanDigest', 64) ~= planDigest
            or field(shard, 'shardBatchDigest', 64) ~= field(root, 'shardBatch:' .. tostring(batchIndex), 64) then
        return {failure or 'INTENT_MISMATCH'}
    end
end
local member = ARGV[1] .. ':' .. ARGV[2]
local readyScore = redis.call('ZSCORE', ready, member)
local leaseScore = redis.call('ZSCORE', leases, member)
local receiptScore = redis.call('ZSCORE', receipts, member)
local at = integer(field(shard, 'receivedAt', 16), false)
local visible = integer(field(shard, 'startVisibleAt', 16), false)
local attempt = integer(field(shard, 'attempt', 16), true)
local count = integer(field(shard, 'readyWakeupCount', 16), true)
local capacityText = field(shard, 'capacityDeferredAt', 16)
local capacity = capacityText and integer(capacityText, false) or nil
local receiptCount = integer(field(shard, 'receiptRetryCount', 16), true)
local deadline = integer(field(shard, 'receiptDeadlineAt', 16), false)
local fence = field(root, 'fence:' .. ARGV[2], 16)
local started = attempt and attempt > 0 and integer(field(shard, 'startedAt', 16), false) or nil
local receiver = ARGV[23] .. ':' .. ARGV[24]
local token = field(shard, 'attemptToken', 16)
if not at or at < delivered or at > now or not visible or visible < at
        or not attempt or attempt > 2147483647 or not count or count > 2147483647
        or not receiptCount or receiptCount > 2147483647 or not deadline
        or (policy ~= 'STRICT_SNAPSHOT' and receiptCount > receiptRetries)
        or (not reassigned and (receiptCount == 0 and deadline ~= originalDeadline
            or not nativeClaim and receiptCount > 0 and deadline <= originalDeadline))
        or (reassigned and (deadline - timeout < delivered or deadline - timeout > at))
        or field(shard, 'receivedByExecutorId', #receiver) ~= receiver
        or field(shard, 'originExecutorId', #ARGV[36]) ~= ARGV[36]
        or field(shard, 'targetHeartbeatRevision', #ARGV[37]) ~= ARGV[37]
        or not integer(ARGV[37], false) or not hexadecimal(ARGV[38], 32)
        or (capacityText and (not capacity or capacity < at or capacity > now or visible < capacity))
        or (not reassigned and attempt == 0 and (token or fence))
        or (attempt > 0 and (not reassigned or state ~= 'RECEIVED')
            and (not integer(token, false) or token ~= fence or not started or started < at or started > now))
        or receiptScore then
    return {failure or 'STORAGE_MISMATCH'}
end

-- retained 业务作用：确保依赖的记录和恢复索引至少覆盖既有根窗口和本次可见时刻，唤醒不改TTL。
-- 参数说明：
-- - horizon：本次必须保留到的服务端毫秒时刻。
-- 返回：保留期足够时为真，已知可选缺席不创建键。
local function retained(horizon)
    for index, key in ipairs(KEYS) do
        if index ~= 3 then
            local ttl = redis.call('PTTL', key)
            if ttl ~= -1 and ttl ~= -2 and ttl <= horizon - now then
                return false
            end
        end
    end
    return true
end

if state ~= 'RECEIVED' then
    -- 已经进入执行或终态的分片由现有所有者和索引负责；容量裁决不能撤销它。
    if reopenCapacity then
        return {'STALE'}
    end
    local terminalCodes = {
        SUCCEEDED = 'SUCCESS',
        FAILED = 'FAIL_PERMANENT',
        DEAD = 'RETRY',
        CANCELLED = 'CANCELLED',
    }
    if attempt <= oldAttempt then
        return {failure or 'FENCING_REGRESSION'}
    end
    if state == 'RUNNING' then
        local untilText = field(shard, 'leaseUntil', 16)
        local lease = integer(untilText, false)
        if not started or started < visible or not lease or lease <= started or tonumber(leaseScore) ~= lease
                or capacity or field(shard, 'owner', #receiver) ~= receiver then
            return {failure or 'STORAGE_MISMATCH'}
        end
    elseif terminalCodes[state or ''] then
        local finished = integer(field(shard, 'finishedAt', 16), false)
        local result = field(shard, 'resultCode', 14)
        if not started or not finished or finished < started or finished > now or leaseScore or capacity
                or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 1) ~= ''
                or (result ~= terminalCodes[state] and not (state == 'FAILED' and result == 'TIMEOUT')) then
            return {failure or 'STORAGE_MISMATCH'}
        end
    else
        return {failure or 'STORAGE_MISMATCH'}
    end
    if failure then
        return {failure}
    end
    if not readyScore then
        return {'STALE'}
    end
    -- 已合法前进的分片只允许删除本请求实际观察过的旧分数，不能擦除其它坐标或替换当前租约。
    if tonumber(readyScore) ~= oldVisible then
        return {'STALE_OBSERVATION'}
    end
    if not retained(math.max(wait, visible)) then
        return {'RETENTION_LIMIT'}
    end
    redis.call('ZREM', ready, member)
    return {'STALE'}
end

local fields = {'fanoutId', 'rootRunId', 'schedulerQualifier', 'protocolVersion', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardIndex', 'shardTotal', 'seq',
    'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId',
    'parameterPayload', 'state', 'attempt', 'assignmentEpoch', 'assignmentCount', 'receiptRetryCount',
    'readyWakeupCount', 'inboxMessageId', 'receiptDeadlineAt',
    'receivedByExecutorId', 'receivedAt', 'startVisibleAt'}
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
local historicalMessageExit
if reassigned then
    -- PENDING_REASSIGNMENT
    -- 原根只固定初投物理位置；当前唤醒须沿本代次退避或首次交接的真实 Ready、接收者及已退出权威。
    if not reassignedHandoff(shard, policy, currentEpoch, integer(fence, false), now, delivered, timeout, receiptRetries, receiptScore,
            readyScore, leaseScore, baseDelay, nil, state) or redis.call('HSTRLEN', shard, 'resultSummary') > maxSummary then
        return {failure or 'STORAGE_MISMATCH'}
    end
    historicalMessageExit = token ~= ''
else
    local historyFields, historyValid, expiredRetry = 0, true, false
    if attempt > 0 then
        local summary = redis.call('HEXISTS', shard, 'resultSummary') == 1
        local retry = summary and field(shard, 'resultCode', 5) == 'RETRY'
            and redis.call('HSTRLEN', shard, 'resultSummary') <= maxSummary
        expiredRetry = field(shard, 'errorType', 13) == 'LEASE_EXPIRED'
        local bareExpiry = expiredRetry and not summary and redis.call('HEXISTS', shard, 'resultCode') == 0
        historyFields = 4 + (bareExpiry and 1 or (expiredRetry and 3 or 2))
        historyValid = bareExpiry or retry and (not expiredRetry or attempt > 1)
    end
    if redis.call('HLEN', shard) ~= #fields + historyFields + (capacityText and 1 or 0)
            or tonumber(readyScore) ~= visible or leaseScore then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if attempt == 0 then
        -- 非容量等待的正计数必须有真实可见性推进，孤立计数不能凭空得到新的发布资格。
        if not capacity and (at > maximum - baseDelay
                or (count == 0 and visible ~= at + baseDelay) or (count > 0 and visible <= at + baseDelay)) then
            return {'STORAGE_MISMATCH'}
        end
    elseif started >= visible or (capacity and capacity < started)
            or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 0) ~= ''
            or not historyValid then
        -- 已过期的接收者仍需真实旧尝试和空租约；唤醒不会借过期归因生成新的执行权。
        return {failure or 'STORAGE_MISMATCH'}
    end
    historicalMessageExit = expiredRetry
end
-- 通知携带当前持久投递定位。原生领取已经删除原消息时，只能沿已复验的执行历史和原消费组重新唤醒。
local messages = redis.call('XRANGE', inbox, ARGV[26], ARGV[26], 'COUNT', 1)
local original = {'fanoutId', ARGV[1], 'seq', ARGV[2], 'assignmentEpoch', ARGV[3],
    'shardRunId', ARGV[38], 'schedulerQualifier', ARGV[9]}
if #messages == 0 and historicalMessageExit then
    -- 空ID范围只检查固定组仍存在，失去原组时保留当前索引，不创建组或重写共享消息。
    local pending = redis.pcall('XPENDING', inbox, 'redis-job-fanout', '0-0', '0-0', 1)
    if type(pending) ~= 'table' or pending.err then
        return {'STORAGE_MISMATCH'}
    end
else
    if #messages ~= 1 or messages[1][1] ~= ARGV[26] or #messages[1][2] ~= #original then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(original) do
        if messages[1][2][index] ~= value then
            return {'IDENTITY_MISMATCH'}
        end
    end
end
if failure then
    return {failure}
end
if not retained(math.max(wait, visible)) then
    return {'RETENTION_LIMIT'}
end
if visible > now then
    if reassignReady or readySkip then
        return {'STALE_OBSERVATION'}
    end
    return {'NOT_DUE', string.format('%.0f', visible)}
end
-- 到期时只可提交同一观察，避免旧请求跨越容量重置或新一轮重试重新发布。
if attempt ~= oldAttempt or (token or '') ~= ARGV[33] or count ~= oldCount or visible ~= oldVisible
        or receiptCount ~= oldReceiptCount or deadline ~= oldDeadline then
    return {'STALE_OBSERVATION'}
end
local strict = policy == 'STRICT_SNAPSHOT'
-- RETIRE_FANOUT_INBOX
-- SKIP_FANOUT_SHARD
if readySkip then
    -- 按当前耗尽类型裁决，禁止把普通超时当成失联容量，或用旧故障观察撤销仍在线的容量等待。
    if count < maxWakeups or (capacitySkip and not capacity) or (not capacitySkip and capacity) then
        return {'STALE_OBSERVATION'}
    end
    if capacitySkip then
        local selectedAt, drift, budget = integer(ARGV[43], false), integer(ARGV[44], true), integer(ARGV[45], false)
        -- 仅接纳当前跨槽复查窗口内的缺席观察，避免过期的兼容集合撤销后来恢复的目标。
        if not selectedAt or not drift or not budget or budget > 30000
                or now - selectedAt < -drift or now - selectedAt > budget + drift then
            return {'CLOCK_MISMATCH'}
        end
    end
    local reason = capacitySkip and 'CAPACITY_TARGET_LOST' or 'START_TIMEOUT'
    return skipFanoutShard(integer(ARGV[41], false), integer(ARGV[42], false), reason, #messages == 1)
end
if reassignReady then
    -- 尽力策略只允许容量迁移。普通启动失败和容量失联由根策略终止分片，容量证据不能消耗故障配额。
    local policyAllowed = policy == 'REASSIGN_ON_FAILURE' or (policy == 'BEST_EFFORT' and ARGV[40] == 'CAPACITY')
    if not policyAllowed or count < maxWakeups
            or (readyFailure and capacity) or (not readyFailure and not capacity) then
        return {'STALE_OBSERVATION'}
    end
    local target, startup = ARGV[41], ARGV[42]
    local hasTarget = target ~= ''
    local heartbeat, assignmentsLimit, window = integer(ARGV[43], false), integer(ARGV[44], false), integer(ARGV[45], false)
    local targetNow, targetUntil = integer(ARGV[46], false), integer(ARGV[47], false)
    local drift, budget = integer(ARGV[48], true), integer(ARGV[49], false)
    if (hasTarget and (#target > 257 or not string.match(target, '^[A-Za-z0-9][A-Za-z0-9._:-]*$')
                or not string.find(target, ':', 1, true) or target == currentTarget
                or #startup > 128 or not string.match(startup, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') or not heartbeat))
            or (not hasTarget and ((not targetLost and not readyFailure) or startup ~= '' or ARGV[43] ~= '0'))
            or currentEpoch >= maximum or not assignmentsLimit or assignmentsLimit > 2147483647
            or not window or window > math.floor(maximum / assignmentsLimit) then
        return {'LIMIT'}
    end
    -- 新目标的有效期必须覆盖本次同桶撤旧；过去的活跃观察不能授权新代次。
    if not targetNow or not targetUntil or targetUntil <= targetNow or not drift or not budget or budget > 30000
            or now - targetNow < -drift or now - targetNow > budget + drift then
        return {'CLOCK_MISMATCH'}
    end
    if now >= targetUntil - drift then
        return {'EXPIRED'}
    end
    local routes = integer(field(shard, 'capacityRouteTotal', 16) or '0', true)
    local recent = integer(field(shard, 'capacityRouteCount', 16) or '0', true)
    local blockedText = field(shard, 'capacityRouteBlockedAt', 16)
    local blockedAt = integer(blockedText, false)
    if not routes or routes >= maximum or routes > currentEpoch or not recent or recent > routes
            or (blockedText and (not blockedAt or blockedAt > now or recent == 0)) or failure then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local nextCount, useEscape, routeLimit = assignments, false, assignmentsLimit - 1
    local waitForCapability = (targetLost or readyFailure) and not hasTarget
    if targetLost or readyFailure then
        local escaped = field(shard, 'capacityTargetLostEscapeUsed', 1)
        if (escaped and escaped ~= '1') or failure then
            return {failure or 'STORAGE_MISMATCH'}
        end
        -- 普通故障按固定次数收敛；只有容量目标实际失联才允许使用一次特殊出口。
        if hasTarget then
            if assignments < assignmentsLimit then
                nextCount = assignments + 1
            elseif readyFailure or escaped then
                waitForCapability = true
            else
                useEscape = true
            end
        end
    else
        if routeLimit == 0 then
            return {'CAPACITY_ROUTE_EXHAUSTED'}
        end
        if recent >= routeLimit then
            -- 到达突发上限后从封锁时刻计算完整静默窗口；保留现有目标及索引继续等待。
            if not blockedAt then
                redis.call('HSET', shard, 'capacityRouteBlockedAt', string.format('%.0f', now))
                return {'CAPACITY_ROUTE_EXHAUSTED'}
            end
            if now - blockedAt < window * assignmentsLimit then
                return {'CAPACITY_ROUTE_EXHAUSTED'}
            end
            recent = 0
        end
    end
    -- 旧代次和全部截止先撤销，随后公开等待投递的新分配。
    if #messages == 1 then
        local refusal = retireFanoutInbox(inbox, ARGV[26])
        if refusal then
            return {refusal}
        end
    end
    redis.call('ZREM', receipts, member)
    redis.call('ZREM', ready, member)
    redis.call('ZREM', leases, member)
    redis.call('HDEL', shard, 'capacityDeferredAt', 'capacityRouteBlockedAt')
    local nowText = string.format('%.0f', now)
    if targetLost or readyFailure then
        -- 故障改派开始新的路由窗口；累计迁移量和已经使用的一次出口随物理分片保留。
        redis.call('HDEL', shard, 'capacityRouteCount')
        if waitForCapability then
            -- 没有可用替代或退出额度时收紧为能力等待，旧队列已撤销且本片仍由原根看门负责。
            redis.call('HSET', shard, 'state', 'AWAITING_CAPABILITY', 'errorType', 'NO_CAPABLE_EXECUTOR',
                'owner', '', 'attemptToken', '', 'leaseUntil', '', 'inboxMessageId', '',
                'receivedByExecutorId', '', 'receivedAt', '', 'receiptDeadlineAt', '', 'startVisibleAt', '')
            return {'WAITING', ARGV[3], ARGV[25], nowText}
        end
        if useEscape then
            redis.call('HSET', shard, 'capacityTargetLostEscapeUsed', '1')
        end
    else
        recent = recent + 1
        redis.call('HSET', shard, 'capacityRouteCount', string.format('%.0f', recent), 'capacityRouteTotal', string.format('%.0f', routes + 1))
        if recent == routeLimit then
            redis.call('HSET', shard, 'capacityRouteBlockedAt', nowText)
        end
    end
    local nextEpoch = string.format('%.0f', currentEpoch + 1)
    local countText = string.format('%.0f', nextCount)
    redis.call('HSET', shard, 'state', 'AWAITING_RECEIPT', 'targetNodeIdentity', target, 'targetStartupId', startup,
        'targetHeartbeatRevision', ARGV[43], 'assignmentEpoch', nextEpoch, 'assignmentCount', countText,
        'receiptRetryCount', '0', 'readyWakeupCount', '0', 'owner', '', 'attemptToken', '', 'leaseUntil', '',
        'inboxMessageId', '', 'receivedByExecutorId', '', 'receivedAt', '', 'receiptDeadlineAt', '', 'startVisibleAt', '')
    return {'OK', nextEpoch, countText, nowText}
end
if reopenCapacity then
    -- 只有当前容量耗尽仍成立才重置起点，普通唤醒耗尽和不同代次都不能打开新窗口。
    if strict or count < maxWakeups or not capacity then
        return {'STALE_OBSERVATION'}
    end
    if now > maximum - baseDelay then
        return {'CLOCK_MISMATCH'}
    end
    local nextVisible = now + baseDelay
    if not retained(math.max(wait, nextVisible)) then
        return {'RETENTION_LIMIT'}
    end
    -- 当前目标仍负责该分片，从 Redis 时刻开始下一段等待；Ready 到期前无需重新通知。
    redis.call('HSET', shard, 'capacityDeferredAt', string.format('%.0f', now),
        'startVisibleAt', string.format('%.0f', nextVisible), 'readyWakeupCount', '0')
    redis.call('ZADD', ready, nextVisible, member)
    return {'DEFERRED', string.format('%.0f', nextVisible)}
end
if count >= maxWakeups and not strict then
    return {capacity and 'CAPACITY_EXHAUSTED' or 'WAKEUP_EXHAUSTED', string.format('%.0f', count)}
end
-- 截止、计数和保留期均在首写前算清。严格策略也不能通过溢出打开新的执行或发布权。
if count == 2147483647 then
    return {'LIMIT'}
end
local nextCount = count + 1
local delay = baseDelay
if strict and nextCount > maxWakeups then
    local scale = 2 ^ math.min(nextCount - maxWakeups, 16)
    if delay > maxDelay / scale then
        delay = maxDelay
    else
        delay = delay * scale
    end
end
if now > maximum - delay then
    return {'CLOCK_MISMATCH'}
end
local nextVisible = now + delay
if not retained(math.max(wait, nextVisible)) then
    return {'RETENTION_LIMIT'}
end
-- 更新当前计数、可见点和原索引后才通知原目标；后部异常保留原意图的未知责任。
redis.call('HINCRBY', shard, 'readyWakeupCount', 1)
redis.call('HSET', shard, 'startVisibleAt', string.format('%.0f', nextVisible))
redis.call('ZADD', ready, nextVisible, member)
redis.call(ARGV[6], channel, ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[3] .. '|' .. ARGV[26])
return {'OK', string.format('%.0f', nextCount), string.format('%.0f', nextVisible)}
