-- 业务作用：在原执行权和全量物理计数成立时提交分片结果，释放租约并按原重试或最终结果推进同槽责任。
-- KEYS保留原八完成键，之后为全部原序分片；ARGV保留原十四参数，追加二十一项冻结身份与配置控制。
-- 返回原三字段OK、下一状态和Redis时刻，或单项确定拒绝；部分写入不采用、补齐或重发。
if #ARGV ~= 35 then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local failure

-- field 业务作用：在读取之前限制固定控制字段字节数，业务正文和任意字段名不进入完成工作量。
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


-- hexadecimal 业务作用：限定原身份与动作摘要的规范字节形状，损坏控制不能借字段数进入结果提交。
-- 参数说明：
-- - text：已按固定上限读取的控制文本。
-- - size：协议规定的完整十六进制长度。
-- 返回：仅规范小写hex为true，不改写或推导新的控制身份。
local function hexadecimal(text, size)
    return type(text) == 'string' and #text == size and string.match(text, '^[0-9a-f]+$') ~= nil
end

-- present 业务作用：封闭状态对应的必需字段集合，未知字段不能抵消缺失控制而取得完成权。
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

local total, seq = integer(ARGV[26], false), integer(ARGV[12], true)
local batch, startDelay = integer(ARGV[30], false), integer(ARGV[32], false)
local duration, maxWait = integer(ARGV[27], false), integer(ARGV[28], false)
local maxSummary, maxPayload = integer(ARGV[29], false), integer(ARGV[31], false)
local retention, retryDelay = integer(ARGV[9], false), integer(ARGV[8], false)
local maxAttempts, attempt = integer(ARGV[7], false), integer(ARGV[23], false)
local requestEpoch, requestCount = integer(ARGV[13], true), integer(ARGV[22], false)
local completionLimit = integer(ARGV[33], false)
-- 改派代次可以前进而不消耗换节点配额，累计分配数只能由本代次和原首投解释。
if not total or total > 1024 or not seq or seq >= total or #KEYS ~= 8 + total
        or not batch or batch > 1024 or not startDelay or not duration or not maxWait
        or not maxSummary or maxSummary > 16777216 or #ARGV[6] > maxSummary
        or not maxPayload or maxPayload > 16777216 or not retention or not retryDelay
        or not maxAttempts or maxAttempts > 2147483647 or not attempt or attempt > 2147483647
        or not completionLimit or ARGV[10] ~= 'FANOUT'
        or not requestEpoch or not requestCount or requestCount > 2147483647 or requestCount - 1 > requestEpoch
        or KEYS[1] ~= KEYS[9 + seq] then
    return {'LIMIT'}
end
local inputResult = ARGV[5]
if inputResult ~= 'SUCCESS' and inputResult ~= 'FAIL_PERMANENT' and inputResult ~= 'TIMEOUT'
        and inputResult ~= 'CANCELLED' and inputResult ~= 'RETRY' then
    return {'LIMIT'}
end
local shard, leases, ready, receipts, root, watch, completion, gc = unpack(KEYS)
local expectedTypes = {'hash', 'zset', 'zset', 'zset', 'hash', 'zset', 'stream', 'zset'}
-- 任何可预测的错误类型都先拒绝，不能释放租约后才发现计数、就绪或完成流无法发布。
for index = 1, #KEYS do
    local expected = expectedTypes[index] or 'hash'
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= expected and not ((index == 3 or index == 4 or index == 8) and actual == 'none') then
        return {'STORAGE_MISMATCH'}
    end
end
if field(shard, 'state', 32) ~= 'RUNNING' then
    return {failure or 'STATE_MISMATCH'}
end
-- owner、token或assignment替换后立即拒绝，旧结果不能覆盖另一执行责任。
if field(shard, 'owner', #ARGV[2]) ~= ARGV[2] or field(shard, 'attemptToken', #ARGV[3]) ~= ARGV[3] then
    return {failure or 'STALE_OWNER'}
end
if field(shard, 'assignmentEpoch', 16) ~= ARGV[13] then
    return {failure or 'STALE_ASSIGNMENT'}
end
local currentPairs = {{'attempt', 23}, {'assignmentCount', 22}, {'targetNodeIdentity', 24}, {'targetStartupId', 25}}
for _, pair in ipairs(currentPairs) do
    if field(shard, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
-- 只有仍未完成的原桶可以承接结果，已有终态不能被重复累计或发布。
local rootState = field(root, 'state', 32)
if rootState ~= 'COMMITTED' and rootState ~= 'CANCELLING' then
    return {failure or 'STATE_MISMATCH'}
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
local token = integer(ARGV[3], false)
local currentLease = integer(field(shard, 'leaseUntil', 16), false)
if not token or not currentLease then
    return {failure or 'STORAGE_MISMATCH'}
end
-- 已过期控制只能交由恢复流程，迟到业务结果不能借完成操作重新取得写权。
if currentLease <= now then
    return {'LEASE_EXPIRED'}
end
-- 只读观察不提供持续权威，最终同槽提交仍必须保持已复算批次身份的同一根attempt。
if field(root, 'rootAttempt', 16) ~= ARGV[35] then
    return {failure or 'IDENTITY_MISMATCH'}
end
local rootPairs = {{'fanoutId', 11}, {'rootRunId', 17}, {'snapshotId', 18}, {'workerName', 4},
    {'contractRevision', 19}, {'schemaId', 20}, {'wireCodec', 21}, {'shardTotal', 26}, {'schedulerQualifier', 15}}
for _, pair in ipairs(rootPairs) do
    if field(root, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
local committed = integer(field(root, 'committedAt', 16), false)
local created = integer(field(root, 'createdAt', 16), false)
local nativeClaim = false
local createTimeout = integer(field(root, 'createTimeoutMs', 16), false)
local createDeadline = integer(field(root, 'createDeadlineAt', 16), false)
local cursor = integer(field(root, 'deliveryCursor', 16), false)
local nextWatch = integer(field(root, 'nextWatchAt', 16), false)
-- 创建截止沿普通根原准备时刻固定，Begin较晚发生时不能用createdAt重新延长这段窗口。
if not committed or not created or (not nativeClaim and not createTimeout) or not createDeadline or createDeadline <= created
        or (not nativeClaim and createDeadline - created > createTimeout) or created > committed or committed >= createDeadline
        or committed > now or committed > maximum - maxWait
        or not cursor or cursor <= seq or cursor > total or (cursor ~= total and cursor % batch ~= 0)
        or not nextWatch or integer(field(root, 'createdShardCount', 16), false) ~= total
        or (not nativeClaim and field(root, 'commitPreparedAt', 16) ~= field(root, 'committedAt', 16))
        or tonumber(redis.call('ZSCORE', watch, ARGV[11])) ~= nextWatch then
    return {failure or 'STORAGE_MISMATCH'}
end
local wait = committed + maxWait
if rootState == 'COMMITTED' and now >= wait then
    return {'DEADLINE_EXPIRED'}
end
local counterNames = {'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}
local counters, actualCounters, terminal = {}, {0, 0, 0, 0, 0}, 0
for index, name in ipairs(counterNames) do
    local count = integer(field(root, name, 16), true)
    if not count or count > total then
        return {failure or 'COUNT_MISMATCH'}
    end
    counters[index] = count
    terminal = terminal + count
end
if terminal >= total or redis.call('ZSCORE', gc, ARGV[11]) then
    return {'COUNT_MISMATCH'}
end
-- publishResult 业务作用：物理分片分类已与根逐项一致后，在最后一次持权复验中提交分片结果。
-- 参数说明: 无。
-- 返回：拒绝失权或保留期不足的写入，成功时发布重试或终态及其配套索引。
local function publishResult()
    local member = ARGV[11] .. ':' .. ARGV[12]
    if field(shard, 'executionKey', #ARGV[14]) ~= ARGV[14]
            or field(shard, 'workerName', #ARGV[4]) ~= ARGV[4]
            or field(root, 'fence:' .. ARGV[12], 16) ~= ARGV[3]
            or tonumber(redis.call('ZSCORE', leases, member)) ~= currentLease then
        return {failure or 'FENCING_REGRESSION'}
    end
    local result = rootState == 'CANCELLING' and 'CANCELLED' or inputResult
    local retry = result == 'RETRY' and attempt < maxAttempts
    if (retry and retryDelay > maximum - now) or (not retry and retention > maximum - now) then
        return {'CLOCK_MISMATCH'}
    end
    local horizon = retry and now + retryDelay or now + retention
    -- 结果和恢复索引必须覆盖既有责任及本次新责任，完成操作不通过续期物理TTL掩盖不足的保留期。
    for _, key in ipairs(KEYS) do
        local ttl = redis.call('PTTL', key)
        if ttl ~= -1 and ttl ~= -2 and ttl <= math.max(wait, horizon, currentLease) - now then
            return {'RETENTION_LIMIT'}
        end
    end
    local nowText = string.format('%.0f', now)
    -- 先退出原执行索引再发布新状态；任何后部异常都保留原结果意图的Unknown，不把半完成重新当作RUNNING。
    redis.call('ZREM', leases, member)
    redis.call('ZREM', ready, member)
    redis.call('ZREM', receipts, member)
    if retry then
        redis.call('HSET', shard, 'state', 'RECEIVED', 'owner', '', 'leaseUntil', '',
            'resultCode', result, 'resultSummary', ARGV[6], 'startVisibleAt', string.format('%.0f', horizon))
        if nativeClaim and requestEpoch == 0 then
            -- 原生监视器每次通知都会推进 Ready。独立保留本次业务退避截止，避免重复通知把可执行时刻不断推后。
            redis.call('HSET', shard, 'retryNotBefore', string.format('%.0f', horizon), 'readyWakeupCount', '0')
        end
        redis.call('ZADD', ready, horizon, member)
        return {'OK', 'RECEIVED', nowText}
    end
    local nextState = result == 'SUCCESS' and 'SUCCEEDED' or (result == 'CANCELLED' and 'CANCELLED'
        or (result == 'RETRY' and 'DEAD' or 'FAILED'))
    redis.call('HSET', shard, 'state', nextState, 'owner', '', 'leaseUntil', '', 'finishedAt', nowText,
        'resultCode', result, 'resultSummary', ARGV[6])
    local class = nextState == 'SUCCEEDED' and 1 or (nextState == 'FAILED' and 2 or (nextState == 'DEAD' and 3 or 5))
    redis.call('HINCRBY', root, counterNames[class], 1)
    if terminal + 1 == total then
        local failed = counters[2] + counters[3] + ((class == 2 or class == 3) and 1 or 0)
        local cancelled = counters[5] + (class == 5 and 1 or 0)
        local finalState = rootState == 'CANCELLING' and 'CANCELLED' or (failed > 0 and 'FAILED'
            or (counters[4] > 0 and 'PARTIAL_FAILED' or (cancelled == total and 'CANCELLED' or 'SUCCEEDED')))
        -- 全部物理分类先成立才发布桶最终结果；普通根及其串行槽仍由独立聚合权威管理。
        redis.call('HSET', root, 'state', finalState, 'finishedAt', nowText, 'expireAt', string.format('%.0f', horizon))
        if nativeClaim then
            -- 原生协调器依靠看门发现终态，扩展根仍保留原先已经配对的看门时刻。
            redis.call('HSET', root, 'nextWatchAt', nowText)
            redis.call('ZADD', watch, now, ARGV[11])
        end
        redis.call('ZADD', gc, horizon, ARGV[11])
        redis.call('XADD', completion, 'MAXLEN', '~', ARGV[33], '*', 'event', 'FANOUT_COMPLETED',
            'fanoutId', ARGV[11], 'rootRunId', ARGV[17], 'state', finalState)
    end
    return {'OK', nextState, nowText}
end
if nativeClaim then
    -- 原生提交的所有分片、租约与逐类终态计数已由本次同槽复验确认。必须仍是同一执行人的当前分片。
    if nativeClaim.root ~= root or nativeClaim.keys[5 + 2 * seq] ~= shard or nativeClaim.committed ~= field(root, 'committedAt', 16)
            or field(shard, 'protocolVersion', 16) ~= ARGV[16] or field(shard, 'receivedByExecutorId', #ARGV[2]) ~= ARGV[2]
            or redis.call('HEXISTS', shard, 'shardPlanDigest') ~= 0
            or redis.call('HEXISTS', shard, 'shardBatchDigest') ~= 0 or failure then
        return {failure or 'IDENTITY_MISMATCH'}
    end
    return publishResult()
end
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
if not present(root, rootFields) or not hexadecimal(planDigest, 64)
        or field(root, 'shardPlanBatchSize', 16) ~= ARGV[30]
        or integer(field(root, 'shardPlanBatchCount', 16), false) ~= batches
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
local commitId = field(root, 'commitEventId', 41)
if not streamId(commitId) then
    return {failure or 'STORAGE_MISMATCH'}
end
local committedEntries = redis.call('XRANGE', completion, commitId, commitId, 'COUNT', 1)
local commitEvent = {'event', 'FANOUT_COMMITTED', 'fanoutId', ARGV[11], 'rootRunId', ARGV[17],
    'commitIntentDigest', field(root, 'commitIntentDigest', 64), 'shardPlanDigest', planDigest}
if #committedEntries ~= 1 or committedEntries[1][1] ~= commitId or #committedEntries[1][2] ~= #commitEvent then
    return {'STORAGE_MISMATCH'}
end
for index, value in ipairs(commitEvent) do
    if committedEntries[1][2][index] ~= value then
        return {'STORAGE_MISMATCH'}
    end
end
local rootAttempt = integer(field(root, 'rootAttempt', 16), false)
local rootShard = integer(field(root, 'rootScheduleShard', 16), true)
local payloadBytes = integer(field(root, 'shardPlanPayloadBytes', 16), true)
local receiptRetries = integer(field(root, 'fanoutReceiptMaxRetries', 16), true)
local policy = field(root, 'failurePolicy', 32)
local rootName = field(root, 'rootJobName', 128)
-- 聚合定位与原策略也须保持规范，不能在完成最后一片后才把损坏控制交给普通根收尾。
if not rootAttempt or rootAttempt > 2147483647 or not rootShard or rootShard > 2147483647
        or not payloadBytes or payloadBytes > 2147483647 or not receiptRetries or receiptRetries > 2147483647
        or not rootName or not string.match(rootName, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$') or (policy ~= 'REASSIGN_ON_FAILURE' and policy ~= 'STRICT_SNAPSHOT' and policy ~= 'BEST_EFFORT') then
    return {failure or 'STORAGE_MISMATCH'}
end
local protectedAt, extraRoot = nil, 0
local currentCancelDigest, currentCancelStart, currentCancelEnd = nil, nil, nil
if rootState == 'COMMITTED' then
    -- 看门时刻只是后续观察提示，合法推进不撤销当前租约；这里只拒绝回退，索引仍须精确匹配。
    if nextWatch < committed then
        return {'STORAGE_MISMATCH'}
    end
else
    protectedAt = integer(field(root, 'cancelProtectedAt', 16), false)
    local cancelCursor = integer(field(root, 'cancelCursor', 16), true)
    local reasonBytes = redis.call('HSTRLEN', root, 'cancelReason')
    if not protectedAt or protectedAt < committed or protectedAt > now or nextWatch < protectedAt
            or not cancelCursor or cancelCursor >= total
            or not hexadecimal(field(root, 'cancelIntentDigest', 64), 64)
            or reasonBytes == 0 or reasonBytes > 4096 then
        return {failure or 'STORAGE_MISMATCH'}
    end
    extraRoot = 4
    local pending = field(root, 'cancelActionPendingDigest', 64)
    if pending then
        -- 完整取消动作保留同值pending与completed；只有首写前缀不能被完成结果掩盖。
        local actionAt = integer(field(root, 'cancelActionStartedAt', 16), false)
        local actionStart = integer(field(root, 'cancelActionStart', 16), true)
        local actionCount = integer(field(root, 'cancelActionCount', 16), false)
        local actionNext = integer(field(root, 'cancelActionNextCursor', 16), true)
        local cancelled = integer(field(root, 'cancelActionCancelled', 16), true)
        local signalled = integer(field(root, 'cancelActionSignalled', 16), true)
        if not hexadecimal(pending, 64) or field(root, 'cancelActionCompletedDigest', 64) ~= pending
                or not actionAt or actionAt < protectedAt or actionAt > now
                or integer(field(root, 'cancelActionCompletedAt', 16), false) ~= actionAt
                or not integer(field(root, 'cancelActionRevision', 16), false)
                or not actionStart or not actionCount or actionStart + actionCount > total
                or actionNext ~= (actionStart + actionCount == total and 0 or actionStart + actionCount)
                or actionNext ~= cancelCursor or not cancelled or not signalled or cancelled + signalled > actionCount
                or integer(field(root, 'cancelActionNextWatchAt', 16), false) ~= nextWatch
                or nextWatch ~= actionAt + (actionNext == 0 and startDelay or 0) then
            return {failure or 'INCOMPLETE'}
        end
        currentCancelDigest, currentCancelStart, currentCancelEnd = pending, actionStart, actionStart + actionCount
        extraRoot = extraRoot + 11
    elseif cancelCursor ~= 0 or nextWatch ~= protectedAt then
        return {'INCOMPLETE'}
    end
end
local batchDigests, messages, deliveredTimes, receiptDeadlines = {}, {}, {}, {}
local timeout = integer(field(root, 'fanoutReceiptTimeoutMs', 16), false)
if not timeout then
    return {failure or 'STORAGE_MISMATCH'}
end
for index = 0, batches - 1 do
    local digest = field(root, 'shardBatch:' .. tostring(index), 64)
    if not hexadecimal(digest, 64) then
        return {failure or 'INCOMPLETE'}
    end
    batchDigests[index] = digest
    if index < published then
        local marker = field(root, 'deliveryBatch:' .. tostring(index), 131072)
        local ok, ledger = pcall(cjson.decode, marker or '')
        local begin = index * batch
        if not ok or type(ledger) ~= 'table' or #ledger ~= 5 or not hexadecimal(ledger[1], 64)
                or type(ledger[5]) ~= 'table' or cjson.encode(ledger) ~= marker then
            return {'INTENT_MISMATCH'}
        end
        local at, deadline, finish = integer(ledger[2], false), integer(ledger[3], false), integer(ledger[4], false)
        if not at or at < committed or at > now or at > maximum - timeout or deadline ~= at + timeout
                or finish ~= math.min(begin + batch, total) or finish > cursor or #ledger[5] ~= finish - begin then
            return {'INTENT_MISMATCH'}
        end
        for offset, id in ipairs(ledger[5]) do
            if not streamId(id) then
                return {'INTENT_MISMATCH'}
            end
            messages[begin + offset - 1], deliveredTimes[begin + offset - 1], receiptDeadlines[begin + offset - 1] = id, at, ledger[3]
        end
    end
end
local baseFields = {'fanoutId', 'rootRunId', 'schedulerQualifier', 'protocolVersion', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardIndex', 'shardTotal', 'seq',
    'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId',
    'parameterPayload', 'state', 'attempt', 'assignmentEpoch', 'assignmentCount', 'receiptRetryCount',
    'readyWakeupCount', 'shardPlanDigest', 'shardBatchDigest'}
local receivedFields = {'receivedByExecutorId', 'receivedAt', 'startVisibleAt'}
local runningFields = {'attemptToken', 'owner', 'startedAt', 'leaseUntil'}
local origin = field(shard, 'originExecutorId', 386)
if not origin or origin == '' then
    return {failure or 'IDENTITY_MISMATCH'}
end
local fences = 0
for position = 0, total - 1 do
    local key, member = KEYS[9 + position], ARGV[11] .. ':' .. tostring(position)
    local state = field(key, 'state', 32)
    local rowAttempt = integer(field(key, 'attempt', 16), true)
    local fenceText = field(root, 'fence:' .. tostring(position), 16)
    local fence = fenceText and integer(fenceText, false) or nil
    if fenceText then
        if not fence or position >= cursor then
            return {failure or 'FENCING_REGRESSION'}
        end
        fences = fences + 1
    end
    for _, pair in ipairs(rootPairs) do
        if field(key, pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
            return {failure or 'IDENTITY_MISMATCH'}
        end
    end
    local protocol = integer(field(key, 'protocolVersion', 16), false)
    local epoch = integer(field(key, 'assignmentEpoch', 16), true)
    local node, startup = field(key, 'targetNodeIdentity', 257), field(key, 'targetStartupId', 128)
    local receiver = node and startup and (node .. ':' .. startup) or nil
    local capacityText = field(key, 'capacityDeferredAt', 16)
    local capacityAt = capacityText and integer(capacityText, false) or nil
    local wakeups = integer(field(key, 'readyWakeupCount', 16), true)
    local receiptCount = integer(field(key, 'receiptRetryCount', 16), true)
    local awaitingCapability = state == 'AWAITING_CAPABILITY' and field(key, 'errorType', 19) == 'NO_CAPABLE_EXECUTOR'
    local cancelledBeforeExecution = state == 'CANCELLED' and redis.call('HEXISTS', key, 'cancelBatchIntentDigest') == 1
    local skipReason = state == 'SKIPPED' and field(key, 'resultSummary', 20) or nil
    local capacitySkipped = skipReason == 'CAPACITY_TARGET_LOST'
    local startupSkipped = skipReason == 'START_TIMEOUT' or capacitySkipped
    local executionHistory = rowAttempt and rowAttempt > 0 and (state == 'RECEIVED' or state == 'RUNNING' or state == 'AWAITING_CAPABILITY'
        or state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD' or state == 'CANCELLED')
    -- 原生领取会清容量标记；容量失联和取消可以保留该时刻，兄弟完成须进一步核对它对应的已退出责任。
    if not present(key, baseFields) or not protocol or protocol > tonumber(ARGV[16])
            or not rowAttempt or rowAttempt > 2147483647 or not receiver or node == '' or startup == ''
            or field(key, 'seq', 16) ~= tostring(position) or field(key, 'shardIndex', 16) ~= tostring(position)
            or field(key, 'executionKey', 512) ~= ARGV[15] .. ':' .. ARGV[34] .. ':' .. member
            or not epoch
            or not receiptCount or receiptCount > 2147483647
            or (policy ~= 'STRICT_SNAPSHOT' and receiptCount > receiptRetries)
            or not wakeups or wakeups > 2147483647
            or (capacitySkipped and (not capacityAt or not wakeups or wakeups == 0))
            or (capacityText and (not capacityAt or capacityAt > now
                or (state ~= 'RECEIVED' and not cancelledBeforeExecution and not capacitySkipped)))
            or (not capacityText and wakeups ~= 0 and state ~= 'RECEIVED' and not executionHistory
                and not cancelledBeforeExecution and not awaitingCapability and not startupSkipped)
            or field(key, 'originExecutorId', #origin) ~= origin
            or not integer(field(key, 'targetHeartbeatRevision', 16), false)
            or field(key, 'shardPlanDigest', 64) ~= planDigest
            or field(key, 'shardBatchDigest', 64) ~= batchDigests[math.floor(position / batch)]
            or redis.call('HSTRLEN', key, 'parameterPayload') > math.floor((maxPayload + 2) / 3) * 4 then
        return {failure or 'STORAGE_MISMATCH'}
    end
    local receiptScore, readyScore, leaseScore = redis.call('ZSCORE', receipts, member), redis.call('ZSCORE', ready, member), redis.call('ZSCORE', leases, member)
    local publishedRow = position < cursor
    local currentReceiptDeadline = publishedRow and integer(field(key, 'receiptDeadlineAt', 16), false) or nil
    local reassignedClass
    if epoch > 0 or awaitingCapability then
        -- 改派兄弟仍是同一物理分片；先证实本代次的结果或当前责任，再与根计数逐类对账。
        reassignedClass = reassignedTerminalCounters[state]
        local expired = state == 'AWAITING_CAPABILITY' and field(key, 'errorType', 19) == 'LEASE_EXPIRED'
        local receiveDelay = (state == 'RECEIVED' or state == 'RUNNING' or reassignedClass or expired) and startDelay or nil
        local leaseDuration = state == 'RUNNING' and duration or nil
        if not publishedRow or (state ~= 'AWAITING_RECEIPT' and not receiveDelay and not awaitingCapability)
                or not reassignedHandoff(key, policy, epoch, fence, now, deliveredTimes[position], timeout, receiptRetries, receiptScore,
                    readyScore, leaseScore, receiveDelay, leaseDuration, state) then
            return {failure or 'STORAGE_MISMATCH'}
        end
    elseif field(key, 'assignmentCount', 1) ~= '1' then
        return {failure or 'STORAGE_MISMATCH'}
    elseif publishedRow then
        local initialReceiptDeadline = integer(receiptDeadlines[position], false)
        -- 完成与兄弟分类必须保留同一消息的接收重发历史，不能把已确认重发的片误当作污染或把半写计数当作完整进展。
        if field(key, 'inboxMessageId', 41) ~= messages[position]
                or not currentReceiptDeadline or not initialReceiptDeadline
                or (receiptCount == 0 and currentReceiptDeadline ~= initialReceiptDeadline)
                or (receiptCount > 0 and currentReceiptDeadline <= initialReceiptDeadline) then
            return {failure or 'INTENT_MISMATCH'}
        end
    elseif receiptCount ~= 0 or redis.call('HEXISTS', key, 'inboxMessageId') ~= 0 or redis.call('HEXISTS', key, 'receiptDeadlineAt') ~= 0 then
        return {'INCOMPLETE'}
    end
    if cancelledBeforeExecution then
        -- 当前完成动作覆盖的片必须保留同一意图，错配记录不能借当前owner完成推进根计数。
        if currentCancelDigest and position >= currentCancelStart and position < currentCancelEnd
                and field(key, 'cancelBatchIntentDigest', 64) ~= currentCancelDigest then
            return {failure or 'INTENT_MISMATCH'}
        end
        local finished = integer(field(key, 'finishedAt', 16), false)
        local hasReceived = redis.call('HEXISTS', key, 'receivedAt') == 1
        local hasHistory = rowAttempt > 0
        local expectedCount = 26 + (publishedRow and 2 or 0) + (hasReceived and 3 or 0) + 6 + (hasHistory and 3 or 0)
            + (capacityAt and 1 or 0)
        local received = hasReceived and integer(field(key, 'receivedAt', 16), false) or nil
        local visible = hasReceived and integer(field(key, 'startVisibleAt', 16), false) or nil
        local started = hasHistory and integer(field(key, 'startedAt', 16), false) or nil
        -- 未接收片不可能有Ready唤醒历史，取消意图不能让孤立计数变成已接收证据。
        if not hasReceived and wakeups ~= 0 then
            return {'STORAGE_MISMATCH'}
        end
        -- 取消可以早于原可见时刻，容量历史必须先于真实完成且不早于原接收及执行；不能用未来或孤立容量字段解释终态。
        if capacityAt and (not hasReceived or not received or not visible or capacityAt < received
                or visible < capacityAt or not finished or capacityAt > finished
                or (hasHistory and (not started or capacityAt < started))) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        if hasReceived and (not publishedRow or not received or received < deliveredTimes[position]
                or received > now or received > maximum - startDelay or not visible
                or field(key, 'receivedByExecutorId', #receiver) ~= receiver
                or (not hasHistory and not capacityAt
                    and ((wakeups == 0 and visible ~= received + startDelay)
                        or (wakeups > 0 and visible <= received + startDelay)))
                or (hasHistory and (not started
                    or started < received or started >= visible or not finished or started > finished)))
                or (hasHistory and not hasReceived) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        if rootState ~= 'CANCELLING' or not finished or finished < protectedAt or finished > now
                or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 1) ~= '0'
                or field(key, 'resultCode', 9) ~= 'CANCELLED' or field(key, 'errorType', 9) ~= 'CANCELLED'
                or not hexadecimal(field(key, 'cancelBatchIntentDigest', 64), 64)
                or receiptScore or readyScore or leaseScore or redis.call('HLEN', key) ~= expectedCount
                or redis.call('HEXISTS', key, 'cancelRequestedAt') ~= 0
                or (hasReceived and not present(key, receivedFields))
                or (hasHistory and (not present(key, runningFields) or not fence
                    or field(key, 'attemptToken', 16) ~= fenceText or redis.call('HEXISTS', key, 'resultSummary') ~= 1
                    or redis.call('HSTRLEN', key, 'resultSummary') > 16777216))
                or (not hasHistory and fence) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        actualCounters[5] = actualCounters[5] + 1
    elseif epoch > 0 or awaitingCapability then
        if reassignedClass then
            actualCounters[reassignedClass] = actualCounters[reassignedClass] + 1
        end
    elseif skipReason == 'RECEIPT_TIMEOUT' then
        local finished = integer(field(key, 'finishedAt', 16), false)
        -- 回执耗尽可在首次接收前终止，只有同一原消息、完整耗尽时刻及退权后的结果才能供兄弟完成对账。
        if policy ~= 'BEST_EFFORT' or not publishedRow or receiptCount ~= receiptRetries
                or not finished or finished < currentReceiptDeadline or finished > now
                or rowAttempt ~= 0 or wakeups ~= 0 or fence or receiptScore or readyScore or leaseScore
                or field(key, 'resultCode', 7) ~= 'SKIPPED'
                or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                or redis.call('HLEN', key) ~= 33 then
            return {failure or 'STORAGE_MISMATCH'}
        end
        actualCounters[4] = actualCounters[4] + 1
    elseif startupSkipped then
        local finished = integer(field(key, 'finishedAt', 16), false)
        local received = integer(field(key, 'receivedAt', 16), false)
        local visible = integer(field(key, 'startVisibleAt', 16), false)
        local started = integer(field(key, 'startedAt', 16), false)
        local token = integer(field(key, 'attemptToken', 16), false)
        local expiry = field(key, 'errorType', 13)
        local fields = 36 + (capacityAt and 1 or 0)
        -- 有旧尝试时，完整 fence 和已退权的接收时序仍须匹配。首次启动超时不能凭空带执行历史。
        local historyValid = not fence and not started and not token and not expiry
            and received and visible and received <= maximum - startDelay
            and (capacitySkipped or (wakeups == 0 and visible == received + startDelay
                or wakeups > 0 and visible > received + startDelay))
        if rowAttempt > 0 then
            fields = 38 + (expiry and 1 or 0) + (capacityAt and 1 or 0)
            historyValid = token and fence == token and received and started and visible
                and started >= received and started < visible and (not expiry or expiry == 'LEASE_EXPIRED')
                and (not capacityAt or capacityAt >= started)
        end
        if policy ~= 'BEST_EFFORT' or not publishedRow or not received or received < deliveredTimes[position]
                or not visible or not finished or finished < visible or finished > now or not historyValid
                or (capacityAt and (capacityAt < received or visible <= capacityAt))
                or field(key, 'receivedByExecutorId', #receiver) ~= receiver
                or field(key, 'resultCode', 7) ~= 'SKIPPED' or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                or receiptScore or readyScore or leaseScore or redis.call('HLEN', key) ~= fields then
            return {failure or 'STORAGE_MISMATCH'}
        end
        actualCounters[4] = actualCounters[4] + 1
    elseif state == 'AWAITING_RECEIPT' then
        if rowAttempt ~= 0 or fence or readyScore or leaseScore
                or redis.call('HLEN', key) ~= 26 + (publishedRow and 2 or 0)
                or (publishedRow and tonumber(receiptScore) ~= currentReceiptDeadline)
                or (not publishedRow and receiptScore) then
            return {'STORAGE_MISMATCH'}
        end
    else
        if not publishedRow or not present(key, receivedFields) then
            return {'INCOMPLETE'}
        end
        local received = integer(field(key, 'receivedAt', 16), false)
        local visible = integer(field(key, 'startVisibleAt', 16), false)
        local cancellation = field(key, 'cancelRequestedAt', 16)
        local cancellationAt = cancellation and integer(cancellation, true) or nil
        -- 可见时刻可以经过容量等待改写，运行态沿真实接收与开始时序核对，不能从已清除的容量历史反推固定延迟。
        if not received or received < deliveredTimes[position] or received > now or received > maximum - startDelay
                or not visible or visible < received
                or (capacityAt and (capacityAt < received or visible < capacityAt))
                or field(key, 'receivedByExecutorId', #receiver) ~= receiver or receiptScore
                or (cancellation and (not cancellationAt or cancellationAt > now)) then
            return {failure or 'STORAGE_MISMATCH'}
        end
        local extra = (cancellation and 1 or 0) + (capacityAt and 1 or 0)
        if state == 'RECEIVED' and rowAttempt == 0 then
            -- 已唤醒兄弟仍没有执行权，当前Ready分数与推进后的可见点共同证明它不应阻断另一片真实完成。
            if fence or leaseScore or tonumber(readyScore) ~= visible
                    or (not capacityAt and ((wakeups == 0 and visible ~= received + startDelay)
                        or (wakeups > 0 and visible <= received + startDelay)))
                    or redis.call('HLEN', key) ~= 31 + extra or cancellation then
                return {'STORAGE_MISMATCH'}
            end
        else
            local rowToken = integer(field(key, 'attemptToken', 16), false)
            local started = integer(field(key, 'startedAt', 16), false)
            if not present(key, runningFields) or not rowToken or fence ~= rowToken or not started or started > now
                    or rowAttempt <= 0 then
                return {failure or 'STORAGE_MISMATCH'}
            end
            if state == 'RECEIVED' or state == 'RUNNING' then
                local history = state == 'RECEIVED' or rowAttempt > 1
                local fields = 0
                if history then
                    local summary = redis.call('HEXISTS', key, 'resultSummary') == 1
                    local retry = summary and field(key, 'resultCode', 5) == 'RETRY'
                        and redis.call('HSTRLEN', key, 'resultSummary') <= 16777216
                    local expired = state == 'RECEIVED' and field(key, 'errorType', 13) == 'LEASE_EXPIRED'
                    local bareExpiry = expired and not summary and redis.call('HEXISTS', key, 'resultCode') == 0
                    -- 到期的兄弟片仍未结算；完整重试或真实撤权历史必须和当前空租约及 Ready 点联合成立。
                    if not bareExpiry and (not retry or expired and rowAttempt <= 1) then
                        return {failure or 'STORAGE_MISMATCH'}
                    end
                    fields = bareExpiry and 1 or (expired and 3 or 2)
                end
                if redis.call('HLEN', key) ~= 35 + fields + extra then
                    return {'STORAGE_MISMATCH'}
                end
                if state == 'RECEIVED' then
                    -- 容量改写只影响待执行可见时刻；历史attempt的fence、RETRY结果及空owner仍须共同成立。
                    if leaseScore or tonumber(readyScore) ~= visible or started < received or started >= visible
                            or (capacityAt and capacityAt < started)
                            or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= '' or cancellation then
                        return {failure or 'STORAGE_MISMATCH'}
                    end
                else
                    local lease = integer(field(key, 'leaseUntil', 16), false)
                    if started < visible or started > maximum - duration or not lease or lease < started + duration
                            or lease - now > duration or tonumber(leaseScore) ~= lease or readyScore
                            or field(key, 'owner', #receiver) ~= receiver then
                        return {failure or 'STORAGE_MISMATCH'}
                    end
                end
            elseif state == 'AWAITING_CAPABILITY' then
                local summary = redis.call('HEXISTS', key, 'resultSummary') == 1
                -- 兄弟片的合法到期撤权既不能被算为已完成，也不能阻断当前执行中分片正常完成。
                if policy ~= 'REASSIGN_ON_FAILURE' or field(key, 'errorType', 13) ~= 'LEASE_EXPIRED' or started < visible
                        or leaseScore or readyScore or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                        or (summary and (field(key, 'resultCode', 5) ~= 'RETRY' or redis.call('HSTRLEN', key, 'resultSummary') > 16777216))
                        or redis.call('HLEN', key) ~= 36 + (summary and 2 or 0) + extra then
                    return {failure or 'STORAGE_MISMATCH'}
                end
            else
                local finished = integer(field(key, 'finishedAt', 16), false)
                local result = field(key, 'resultCode', 14)
                local class = state == 'SUCCEEDED' and 1 or (state == 'FAILED' and 2 or (state == 'DEAD' and 3 or (state == 'CANCELLED' and 5 or nil)))
                local summary = redis.call('HEXISTS', key, 'resultSummary') == 1
                local expired = class == 3 and result == 'LEASE_EXPIRED' and field(key, 'errorType', 13) == 'LEASE_EXPIRED'
                local recoveredCancel = class == 5 and result == 'CANCELLED' and field(key, 'errorType', 15) == 'ROOT_CANCELLING'
                local recovered = expired or recoveredCancel
                if not class or not finished or finished < started or started < visible or finished > now
                        or field(key, 'owner', 0) ~= '' or field(key, 'leaseUntil', 0) ~= ''
                        or readyScore or leaseScore or redis.call('HLEN', key) ~= 38 + extra + (recovered and summary and 1 or 0)
                        or not recovered and not summary or redis.call('HSTRLEN', key, 'resultSummary') > 16777216
                        or (class == 1 and result ~= 'SUCCESS') or (class == 2 and result ~= 'FAIL_PERMANENT' and result ~= 'TIMEOUT')
                        or (class == 3 and result ~= 'RETRY' and not expired) or (class == 5 and result ~= 'CANCELLED') then
                    return {failure or 'STORAGE_MISMATCH'}
                end
                actualCounters[class] = actualCounters[class] + 1
            end
        end
    end
end
local capabilityText = field(root, 'capabilityCursor', 16)
local capability = integer(capabilityText or '0', true)
-- 扫描位置不参与结果归属，单独复验规范字段，再核对其它完成证据的精确总数。
if not capability or capability > total
        or redis.call('HLEN', root) ~= #rootFields + batches + published + fences + extraRoot + (capabilityText and 1 or 0) then
    return {'INCOMPLETE'}
end
-- 当前片仍运行，所有其它物理终态必须与根逐类相符；相同总数不能证明可以发布最后一个结果。
for index, count in ipairs(actualCounters) do
    if count ~= counters[index] then
        return {'COUNT_MISMATCH'}
    end
end
if failure then
    return {failure}
end
return publishResult()
