-- 业务作用：复验原根和当前分配后推进回执截止并重新发布当前目标通知，陈旧清理仍计入真实写责任。
-- KEYS[1..3]：原shard、receipts、notify；其后为root、ready、leases、watch、completion、gc。
-- ARGV[1..8]：原回执前缀；其后为当前源、根、目标、消息及有界提交门禁。
-- 正代次另外提供当前inbox和原物理分片RunID，保证重发信号能定位现存正文。
-- FAILURE 在原回执耗尽后携带同槽收件及候选登记证据，撤销旧责任并推进故障改派或等待。
-- SKIP 在 BEST_EFFORT 原回执耗尽时携带同桶物理位置，原子跳过并推进聚合。
-- 返回：原正常回执结局或封闭拒绝，不创建消息、授予执行权或完成普通根。
local reassigned = ARGV[3] ~= '0'
local extra = reassigned and 1 or 0
local receiptFailure = #KEYS == 10 and #ARGV == 42 and ARGV[33] == 'FAILURE'
local receiptSkip = #ARGV == 36 and ARGV[33] == 'SKIP'
if not receiptFailure and not receiptSkip and (#KEYS ~= 9 + extra or #ARGV ~= 31 + extra) then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local failure

-- field 业务作用：在读取之前限制固定控制字段字节数，业务正文和任意字段名不进入回执延后工作量。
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


-- hexadecimal 业务作用：限定原身份与动作摘要的规范字节形状，损坏控制不能借字段数进入回执提交。
-- 参数说明：
-- - text：已按固定上限读取的控制文本。
-- - size：协议规定的完整十六进制长度。
-- 返回：仅规范小写hex为true，不改写或推导新的控制身份。
local function hexadecimal(text, size)
    return type(text) == 'string' and #text == size and string.match(text, '^[0-9a-f]+$') ~= nil
end

-- present 业务作用：封闭状态对应的必需字段集合，未知字段不能抵消缺失控制而取得回执延后权。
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


local shard, receipts, channel, root, ready, leases, watch, completion, gc, inbox = unpack(KEYS)
local total, seq = integer(ARGV[21], false), integer(ARGV[2], true)
local maxRetries, baseDelay, maxDelay = integer(ARGV[4], true), integer(ARGV[5], false), integer(ARGV[8], false)
local maxWait, batch, maxPayload = integer(ARGV[27], false), integer(ARGV[28], false), integer(ARGV[29], false)
local rootAttempt, oldCount, oldDeadline = integer(ARGV[13], false), integer(ARGV[30], true), integer(ARGV[31], false)
local requestedEpoch, assignments = integer(ARGV[3], true), integer(ARGV[25], false)
if not total or total > 1024 or not seq or seq >= total or not requestedEpoch or not assignments
        or assignments > 2147483647 or assignments - 1 > requestedEpoch
        or ((reassigned or receiptFailure) and not hexadecimal(ARGV[32], 32))
        or (reassigned and ARGV[7] == 'STRICT_SNAPSHOT') or (receiptFailure and ARGV[7] ~= 'REASSIGN_ON_FAILURE')
        or (receiptSkip and (ARGV[7] ~= 'BEST_EFFORT' or not hexadecimal(ARGV[32], 32) or #KEYS ~= 10 + total))
        or not maxRetries or maxRetries > 2147483647 or not baseDelay or not maxDelay
        or not maxWait or not batch or batch > 1024 or not maxPayload or maxPayload > 16777216
        or not rootAttempt or rootAttempt > 2147483647 or not oldCount or oldCount > 2147483647 or not oldDeadline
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
-- 已关闭根只交给原取消或收敛路径，不能以清理陈旧回执的名义继续对另一根发布。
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
-- 已接收分片或能力等待已退出原回执阶段，旧耗尽请求不能借陈旧索引改变后继责任。
if (receiptFailure or receiptSkip) and state ~= 'AWAITING_RECEIPT' then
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
-- 原根等待窗口已经耗尽时只允许既有恢复流程收敛，回执请求不能延长该权威。
if now >= wait then
    return {'DEADLINE_EXPIRED'}
end
local policy = field(root, 'failurePolicy', 32)
local timeout = integer(field(root, 'fanoutReceiptTimeoutMs', 16), false)
local receiptRetries = integer(field(root, 'fanoutReceiptMaxRetries', 16), true)
if timeout ~= baseDelay or receiptRetries ~= maxRetries or policy ~= ARGV[7] then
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
    -- 能力轮询与原消息的回执截止分别推进，只有规范游标可出现在已复验的根控制字典中。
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
    -- 首投账只固定原物理位置，改派后的正文须从当前目标的inbox重新证明。
    if (not reassigned and ledger[5][seq - begin + 1] ~= ARGV[26])
            or field(shard, 'shardPlanDigest', 64) ~= planDigest
            or field(shard, 'shardBatchDigest', 64) ~= field(root, 'shardBatch:' .. tostring(batchIndex), 64) then
        return {failure or 'INTENT_MISMATCH'}
    end
end
local member = ARGV[1] .. ':' .. ARGV[2]
if state ~= 'AWAITING_RECEIPT' then
    local successors = {RECEIVED=true, RUNNING=true, SUCCEEDED=true, FAILED=true, DEAD=true, SKIPPED=true, CANCELLED=true}
    if not successors[state or ''] or failure then
        return {failure or 'STORAGE_MISMATCH'}
    end
    -- 同一原目标已进入后继状态，回执索引才属于可删除的陈旧坐标；该分支也是真实写提交。
    redis.call('ZREM', receipts, member)
    return {'STALE'}
end
local fields = {'fanoutId', 'rootRunId', 'schedulerQualifier', 'protocolVersion', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardIndex', 'shardTotal', 'seq',
    'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId',
    'parameterPayload', 'state', 'attempt', 'assignmentEpoch', 'assignmentCount', 'receiptRetryCount',
    'readyWakeupCount', 'inboxMessageId', 'receiptDeadlineAt'}
local count = integer(field(shard, 'receiptRetryCount', 16), true)
local deadline = integer(field(shard, 'receiptDeadlineAt', 16), false)
local heartbeat = integer(field(shard, 'targetHeartbeatRevision', 16), false)
local origin = field(shard, 'originExecutorId', 386)
local receiptScore = redis.call('ZSCORE', receipts, member)
local readyScore = redis.call('ZSCORE', ready, member)
local leaseScore = redis.call('ZSCORE', leases, member)
if not nativeClaim then
    fields[#fields + 1] = 'shardPlanDigest'
    fields[#fields + 1] = 'shardBatchDigest'
end
if not present(shard, fields)
        or not heartbeat or not origin or not string.match(origin, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
        or not count or count > 2147483647 or count < oldCount or not deadline or deadline < oldDeadline
        or redis.call('HSTRLEN', shard, 'parameterPayload') > math.floor((maxPayload + 2) / 3) * 4
        or tonumber(receiptScore) ~= deadline or readyScore or leaseScore then
    return {failure or 'STORAGE_MISMATCH'}
end
local fence = field(root, 'fence:' .. ARGV[2], 16)
if reassigned then
    -- PENDING_REASSIGNMENT
    -- 重发只沿当前未接收形态，校验旧尝试已退出及当前消息完整后才能推进本次冻结的截止。
    if not reassignedHandoff(shard, policy, currentEpoch, integer(fence, false), now, delivered, timeout, receiptRetries,
            receiptScore, readyScore, leaseScore) then
        return {failure or 'STORAGE_MISMATCH'}
    end
elseif redis.call('HLEN', shard) ~= #fields or field(shard, 'attempt', 16) ~= '0'
        or field(shard, 'readyWakeupCount', 16) ~= '0' or fence
        or (count == 0 and deadline ~= originalDeadline)
        or (not nativeClaim and count > 0 and deadline <= originalDeadline) then
    return {failure or 'STORAGE_MISMATCH'}
end
if reassigned or receiptFailure or receiptSkip then
    local original = {'fanoutId', ARGV[1], 'seq', ARGV[2], 'assignmentEpoch', ARGV[3],
        'shardRunId', ARGV[32], 'schedulerQualifier', ARGV[9]}
    local messages = redis.call('XRANGE', inbox, ARGV[26], ARGV[26], 'COUNT', 1)
    if #messages ~= 1 or messages[1][1] ~= ARGV[26] or #messages[1][2] ~= #original then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(original) do
        if messages[1][2][index] ~= value then
            return {'IDENTITY_MISMATCH'}
        end
    end
    if count ~= oldCount or deadline ~= oldDeadline then
        return {'STALE_OBSERVATION'}
    end
end
if failure then
    return {failure}
end
if deadline > now then
    if receiptFailure or receiptSkip then
        return {'STALE_OBSERVATION'}
    end
    return {'NOT_DUE', string.format('%.0f', deadline)}
end
local strict = policy == 'STRICT_SNAPSHOT'
-- RETIRE_FANOUT_INBOX
-- SKIP_FANOUT_SHARD
if receiptSkip then
    -- 耗尽必须仍属于当前消息、计数、截止及同一心跳观察，已接收或未到期的分片保留原责任。
    if count ~= maxRetries or heartbeat ~= integer(ARGV[34], false) then
        return {'STALE_OBSERVATION'}
    end
    return skipFanoutShard(integer(ARGV[35], false), integer(ARGV[36], false), 'RECEIPT_TIMEOUT', true)
end
if receiptFailure then
    -- 普通失联只消费当前已经耗尽的原消息；心跳观察改变或重发仍可继续时保留原责任。
    if count ~= maxRetries or heartbeat ~= integer(ARGV[42], false) then
        return {'STALE_OBSERVATION'}
    end
    local target, startup = ARGV[34], ARGV[35]
    local hasTarget = target ~= ''
    local targetHeartbeat, limit = integer(ARGV[36], false), integer(ARGV[37], false)
    local targetNow, targetUntil = integer(ARGV[38], false), integer(ARGV[39], false)
    local drift, budget = integer(ARGV[40], true), integer(ARGV[41], false)
    if (hasTarget and (#target > 257 or not string.match(target, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
                or not string.find(target, ':', 1, true) or target == currentTarget
                or #startup > 128 or not string.match(startup, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$') or not targetHeartbeat))
            or (not hasTarget and (startup ~= '' or ARGV[36] ~= '0'))
            or not limit or limit > 2147483647 or currentEpoch >= maximum then
        return {'LIMIT'}
    end
    -- 候选登记或确认缺席的时刻必须仍落在当前撤旧预算，旧快照不能替代本次权威。
    if not targetNow or not targetUntil or targetUntil <= targetNow or not drift or not budget or budget > 30000
            or now - targetNow < -drift or now - targetNow > budget + drift then
        return {'CLOCK_MISMATCH'}
    end
    if now >= targetUntil - drift then
        return {'EXPIRED'}
    end
    for index, key in ipairs(KEYS) do
        if index ~= 3 then
            local ttl = redis.call('PTTL', key)
            if ttl ~= -1 and ttl ~= -2 and ttl <= wait - now then
                return {'RETENTION_LIMIT'}
            end
        end
    end
    local refusal = retireFanoutInbox(inbox, ARGV[26])
    if refusal then
        return {refusal}
    end
    -- 原消息和截止先退出，再登记一个新的待收件代次，或将同一物理片留给能力轮询。
    redis.call('ZREM', receipts, member)
    redis.call('ZREM', ready, member)
    redis.call('ZREM', leases, member)
    redis.call('HDEL', shard, 'capacityDeferredAt', 'capacityRouteCount', 'capacityRouteBlockedAt')
    redis.call('HSET', shard, 'owner', '', 'attemptToken', '', 'leaseUntil', '', 'inboxMessageId', '',
        'receivedByExecutorId', '', 'receivedAt', '', 'receiptDeadlineAt', '', 'startVisibleAt', '')
    local at = string.format('%.0f', now)
    if not hasTarget or assignments >= limit then
        redis.call('HSET', shard, 'state', 'AWAITING_CAPABILITY', 'errorType', 'NO_CAPABLE_EXECUTOR')
        return {'WAITING', ARGV[3], ARGV[25], at}
    end
    local nextEpoch, nextCount = string.format('%.0f', currentEpoch + 1), string.format('%.0f', assignments + 1)
    redis.call('HSET', shard, 'state', 'AWAITING_RECEIPT', 'targetNodeIdentity', target,
        'targetStartupId', startup, 'targetHeartbeatRevision', ARGV[36], 'assignmentEpoch', nextEpoch,
        'assignmentCount', nextCount, 'receiptRetryCount', '0', 'readyWakeupCount', '0')
    return {'OK', nextEpoch, nextCount, at}
end
if count >= maxRetries and not strict then
    return {'RETRY_EXHAUSTED', string.format('%.0f', count)}
end
-- 计数和安全时刻必须在首写前可完整推进，严格策略也不能通过整数溢出绕开持久恢复边界。
if count == 2147483647 then
    return {'LIMIT'}
end
local nextCount = count + 1
local delay = baseDelay
if strict and nextCount > maxRetries then
    local exponent = math.min(nextCount - maxRetries, 16)
    local scale = 2 ^ exponent
    if delay > maxDelay / scale then
        delay = maxDelay
    else
        delay = delay * scale
    end
end
if now > maximum - delay then
    return {'CLOCK_MISMATCH'}
end
local nextDeadline = now + delay
local horizon = math.max(wait, nextDeadline)
for index, key in ipairs(KEYS) do
    if index ~= 3 then
        local ttl = redis.call('PTTL', key)
        if ttl ~= -1 and ttl ~= -2 and ttl <= horizon - now then
            return {'RETENTION_LIMIT'}
        end
    end
end
-- 完整门禁成立后才推进计数、截止和索引，最后发布原消息通知；后部异常由调用方独立保留Unknown，不能重放探测。
redis.call('HINCRBY', shard, 'receiptRetryCount', 1)
redis.call('HSET', shard, 'receiptDeadlineAt', string.format('%.0f', nextDeadline))
redis.call('ZADD', receipts, nextDeadline, member)
redis.call(ARGV[6], channel, ARGV[1] .. '|' .. ARGV[2] .. '|' .. ARGV[3] .. '|' .. ARGV[26])
return {'OK', string.format('%.0f', nextCount), string.format('%.0f', nextDeadline)}
