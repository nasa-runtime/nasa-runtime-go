-- 业务作用：仅为当前仍存活的Fanout分片续租，按原assignment、fence及完整控制索引拒绝失权或部分发布。
-- KEYS前三项及ARGV前四项为原续租坐标，另三键为root、receipts、ready，后十八参数为冻结身份及合同。
-- 返回完整OK、服务器时刻、新租约和取消信号，或单项拒绝；只更新shard租约及leases，不读取业务正文。
if #KEYS ~= 6 or #ARGV ~= 22 then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local failure

-- field 业务作用：在读取之前限制固定控制字段字节数，业务正文和任意字段名不进入续租工作量。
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

local shard, leases, watch, root, receipts, ready = unpack(KEYS)
local expected = {'hash', 'zset', 'zset', 'hash', 'zset', 'zset'}
-- 可预测的类型和缺席必须在首写之前拒绝，不能用续租为旧半发布补造恢复索引。
for index, kind in ipairs(expected) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= kind and not (index >= 5 and actual == 'none') then
        return {'STORAGE_MISMATCH'}
    end
end
if field(shard, 'state', 32) ~= 'RUNNING' then
    return {failure or 'STATE_MISMATCH'}
end
local rootState = field(root, 'state', 32)
if rootState ~= 'COMMITTED' and rootState ~= 'CANCELLING' then
    return {failure or 'STATE_MISMATCH'}
end
local names = {'fanoutId', 'seq', 'rootRunId', 'snapshotId', 'workerName', 'contractRevision',
    'schemaId', 'wireCodec', 'assignmentEpoch', 'assignmentCount', 'attempt', 'executionKey',
    'targetNodeIdentity', 'targetStartupId', 'shardTotal'}
for index, name in ipairs(names) do
    local value = ARGV[index + 6]
    if field(shard, name, #value) ~= value then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
local protocol = integer(field(shard, 'protocolVersion', 16), false)
if field(shard, 'schedulerQualifier', #ARGV[5]) ~= ARGV[5]
        or not protocol or protocol > tonumber(ARGV[6]) then
    return {failure or 'IDENTITY_MISMATCH'}
end
for _, pair in ipairs({{'fanoutId', 7}, {'rootRunId', 9}, {'snapshotId', 10}, {'workerName', 11},
        {'contractRevision', 12}, {'schemaId', 13}, {'wireCodec', 14}, {'shardTotal', 21}, {'schedulerQualifier', 5}}) do
    local value = ARGV[pair[2]]
    if field(root, pair[1], #value) ~= value then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
-- 所有权已替换时立即拒绝，旧token不能借相同业务坐标推进新attempt的截止。
if field(shard, 'owner', #ARGV[2]) ~= ARGV[2] or field(shard, 'attemptToken', #ARGV[3]) ~= ARGV[3] then
    return {failure or 'STALE_OWNER'}
end
local total, seq = integer(ARGV[21], false), integer(ARGV[8], true)
local attempt, token = integer(ARGV[17], false), integer(ARGV[3], false)
local epoch, count = integer(ARGV[15], true), integer(ARGV[16], false)
if not total or total > 1024 or not seq or seq >= total or not attempt or attempt > 2147483647
        or not token or not epoch or not count or count > 2147483647 or (epoch > 0 and count - 1 > epoch)
        or ARGV[1] ~= ARGV[7] .. ':' .. ARGV[8]
        or field(shard, 'shardIndex', #ARGV[8]) ~= ARGV[8] then
    return {failure or 'LIMIT'}
end
local nativeClaim = false
if nativeClaim and (nativeClaim.root ~= root or nativeClaim.keys[5 + 2 * seq] ~= shard
        or redis.call('HEXISTS', shard, 'shardPlanDigest') ~= 0
        or redis.call('HEXISTS', shard, 'shardBatchDigest') ~= 0) then
    return {'IDENTITY_MISMATCH'}
end
local fields = {'fanoutId', 'rootRunId', 'schedulerQualifier', 'protocolVersion', 'snapshotId',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardIndex', 'shardTotal', 'seq',
    'executionKey', 'targetNodeIdentity', 'targetStartupId', 'targetHeartbeatRevision', 'originExecutorId',
    'parameterPayload', 'state', 'attempt', 'assignmentEpoch', 'assignmentCount', 'receiptRetryCount',
    'readyWakeupCount', 'inboxMessageId', 'receiptDeadlineAt',
    'receivedByExecutorId', 'receivedAt', 'startVisibleAt', 'attemptToken', 'owner', 'startedAt', 'leaseUntil'}
if not nativeClaim then
    fields[#fields + 1] = 'shardPlanDigest'
    fields[#fields + 1] = 'shardBatchDigest'
end
-- 固定字段存在性与数量共同封闭字段集合；参数只检查存在，不读取、复制或重新解释业务正文。
for _, name in ipairs(fields) do
    if redis.call('HEXISTS', shard, name) ~= 1 then
        return {'STORAGE_MISMATCH'}
    end
end
local cancellation = field(shard, 'cancelRequestedAt', 16)
local hasResult = redis.call('HEXISTS', shard, 'resultCode') == 1
local hasSummary = redis.call('HEXISTS', shard, 'resultSummary') == 1
-- 改派可接续没有产生业务结果的过期尝试；任何已有历史须保持完整成对，续租不读取摘要正文。
local history = attempt > 1 and (epoch == 0 or hasResult or hasSummary)
if history and (field(shard, 'resultCode', 5) ~= 'RETRY' or not hasSummary
        or redis.call('HSTRLEN', shard, 'resultSummary') > 16777216)
        or (not history and (hasResult or hasSummary)) then
    return {failure or 'STORAGE_MISMATCH'}
end
local routeTotal, escaped
if epoch > 0 then
    routeTotal = field(shard, 'capacityRouteTotal', 16)
    escaped = field(shard, 'capacityTargetLostEscapeUsed', 1)
    local routes = integer(routeTotal, false)
    -- 续租只承认当前代次之前实际发生过的路由，累计量不能证明存在额外的分配或执行权。
    if (routeTotal and (not routes or routes > epoch)) or (escaped and escaped ~= '1') then
        return {failure or 'STORAGE_MISMATCH'}
    end
end
local retainedFields = (history and 2 or 0) + (cancellation and 1 or 0) + (routeTotal and 1 or 0) + (escaped and 1 or 0)
if redis.call('HLEN', shard) ~= #fields + retainedFields
        or (cancellation and cancellation ~= '' and not integer(cancellation, true)) then
    return {failure or 'STORAGE_MISMATCH'}
end
local lease = integer(field(shard, 'leaseUntil', 16), false)
local started = integer(field(shard, 'startedAt', 16), false)
local received = integer(field(shard, 'receivedAt', 16), false)
local visible = integer(field(shard, 'startVisibleAt', 16), false)
local committed = integer(field(root, 'committedAt', 16), false)
local maximumWait = integer(ARGV[22], false)
if not committed or not maximumWait then
    return {failure or 'STORAGE_MISMATCH'}
end
if epoch > 0 then
    local timeout = integer(field(root, 'fanoutReceiptTimeoutMs', 16), false)
    local retryLimit = integer(field(root, 'fanoutReceiptMaxRetries', 16), true)
    local retries = integer(field(shard, 'receiptRetryCount', 16), true)
    local receiptUntil = integer(field(shard, 'receiptDeadlineAt', 16), false)
    -- 当前执行者须沿本代次的真实接收窗口持权，旧目标的截止不能作为当前租约材料。
    if not received or not timeout or not receiptUntil or not retryLimit or retryLimit > 2147483647 or not retries or retries > retryLimit
            or receiptUntil - committed < timeout * (retries + 1) or receiptUntil - timeout > received then
        return {failure or 'STORAGE_MISMATCH'}
    end
end
-- 普通根等待截止由原桶提交时刻与完整配置共同派生，桶内不保存另一份可被独立改写的等待字段。
if maximumWait > maximum - committed then
    return {'CLOCK_MISMATCH'}
end
local wait = committed + maximumWait
local nextWatch = integer(field(root, 'nextWatchAt', 16), false)
local created = integer(field(root, 'createdShardCount', 16), false)
local cursor = integer(field(root, 'deliveryCursor', 16), false)
local fence = integer(field(root, 'fence:' .. ARGV[8], 16), false)
if failure then
    return {failure}
end
if not lease or not started or not received or not visible or received > visible or visible > started
        or field(shard, 'receivedByExecutorId', #ARGV[2]) ~= ARGV[2] or not wait or not nextWatch
        or created ~= total or not cursor or cursor <= seq or cursor > total
        or tonumber(redis.call('ZSCORE', watch, ARGV[7])) ~= nextWatch
        or tonumber(redis.call('ZSCORE', leases, ARGV[1])) ~= lease
        or redis.call('ZSCORE', receipts, ARGV[1]) or redis.call('ZSCORE', ready, ARGV[1])
        or redis.call('HEXISTS', root, 'deliveryPendingIndex') ~= 0
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') ~= 0 then
    return {failure or 'STORAGE_MISMATCH'}
end
if fence ~= token then
    return {'FENCING_REGRESSION'}
end
local terminal = 0
for _, name in ipairs({'successCount', 'failedCount', 'deadCount', 'skippedCount', 'cancelledCount'}) do
    local value = integer(field(root, name, 16), true)
    if not value or value > total then
        return {failure or 'STORAGE_MISMATCH'}
    end
    terminal = terminal + value
end
if terminal >= total then
    return {'STORAGE_MISMATCH'}
end
local stamp = redis.call('TIME')
if type(stamp) ~= 'table' or #stamp ~= 2 then
    return {'CLOCK_MISMATCH'}
end
local seconds, micros = component(stamp[1], 13, false), component(stamp[2], 6, true)
if not seconds or not micros or micros >= 1000000 then
    return {'CLOCK_MISMATCH'}
end
local now, duration = seconds * 1000 + math.floor(micros / 1000), integer(ARGV[4], false)
if now <= 0 or now > maximum or now % 1 ~= 0 or not duration or duration > maximum - now
        or received < committed or started > now or duration > maximum - started or lease < started + duration then
    return {'CLOCK_MISMATCH'}
end
-- 过期属于恢复状态机，续租不能复活旧owner，也不能掩盖时钟回退导致的新截止缩短。
if lease <= now then
    return {'LEASE_EXPIRED'}
end
local deadline = now + duration
if deadline < lease then
    return {'CLOCK_MISMATCH'}
end
if rootState == 'COMMITTED' and wait <= now then
    return {'DEADLINE_EXPIRED'}
end
if rootState == 'CANCELLING' then
    local protected = field(root, 'cancelProtectedAt', 16)
    local protectedAt = integer(protected, false)
    local cancelCursor = integer(field(root, 'cancelCursor', 16), true)
    local intent = field(root, 'cancelIntentDigest', 64)
    local reasonBytes = redis.call('HSTRLEN', root, 'cancelReason')
    if not protectedAt or protectedAt > now or not cancelCursor or cancelCursor > total
            or not intent or #intent ~= 64 or not string.match(intent, '^[0-9a-f]+$') or nextWatch < protectedAt
            or reasonBytes == 0 or reasonBytes > 4096 then
        return {failure or 'STORAGE_MISMATCH'}
    end
    -- 取消保护不假定Handler已经退出，回执携带原保护时刻，调用方必须关闭本地继续执行意图。
    cancellation = protected
end
for _, key in ipairs(KEYS) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl ~= -2 and ttl <= math.max(wait, deadline) - now then
        return {'RETENTION_LIMIT'}
    end
end
-- 全部门禁先成立，再发布HASH截止与恢复索引；后部异常仍保留可能已发生的续期责任。
redis.call('HSET', shard, 'leaseUntil', string.format('%.0f', deadline))
redis.call('ZADD', leases, deadline, ARGV[1])
return {'OK', string.format('%.0f', now), string.format('%.0f', deadline), cancellation or ''}
