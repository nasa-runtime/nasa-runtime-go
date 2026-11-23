-- 业务作用：只读取原生根的冻结成员、完整提交与待发窗口，核对已发前缀的真实收件。
-- KEYS：根、看门、完成流、收件索引，按序的分片与原 inbox，最后是 Ready 和租约；读取快照仅需根。
-- ARGV：原根身份、范围、协议与正文预算，随后为原快照、分片执行键及 Run ID。
-- 返回：原快照或有界首投窗口；陈旧、部分投递和不相容的持久合同分别拒绝。
local maximum, root = 9007199254740991, KEYS[1]
local oversized = false
local writing = false

-- field 业务作用：限制从持久业务记录取出的字段长度，异常正文不能进入观察结果。
-- 参数说明：
-- - key：原根或分片 HASH。
-- - name：固定字段名。
-- - limit：字段字节预算。
-- 返回：有界值或 nil；超量登记拒绝。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：只以 Redis 能精确表示的非负整数校验时刻、游标和代次。
-- 参数说明：
-- - value：有界的十进制文本。
-- 返回：规范整数或 nil。
local function integer(value)
    if type(value) ~= 'string' or #value > 16 or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        return nil
    end
    local number = tonumber(value)
    if not number or number > maximum then
        return nil
    end
    return number
end

-- streamTime 业务作用：解析原消息 ID，保证持久查找和历史时序没有精度丢失。
-- 参数说明：
-- - id：原生 inbox 消息或 Stream 的高水位 ID。
-- 返回：精确毫秒，非规范或超界时为空。
local function streamTime(id)
    if type(id) ~= 'string' or #id > 41 then
        return nil
    end
    local stamp, sequence = string.match(id, '^([0-9]+)%-([0-9]+)$')
    local millis = integer(stamp)
    if not millis or millis == 0 or #sequence > 20 or (#sequence > 1 and string.sub(sequence, 1, 1) == '0')
            or (#sequence == 20 and sequence > '18446744073709551615') then
        return nil
    end
    return millis
end

-- retiredInitialMessage 业务作用：确认空的原 inbox 确实生成并卸载了当前分片的唯一首投 ID。
-- 参数说明：
-- - inbox：原冻结目标的收件 Stream。
-- - message：原分片登记的首投消息 ID。
-- 返回：生成记录与原 ID 完全相等且没有其它首投记录时为真。
local function retiredInitialMessage(inbox, message)
    if redis.call('XLEN', inbox) ~= 0 then
        return false
    end
    local info = redis.call('XINFO', 'STREAM', inbox)
    -- 部分兼容后端在 Lua 中只从 FULL 返回数组字段。空 Stream 只需读取能够核对原生成 ID 的元数据。
    if #info == 0 then
        info = redis.call('XINFO', 'STREAM', inbox, 'FULL', 'COUNT', 1)
    end
    local generated, deleted, added
    for i = 1, #info, 2 do
        if info[i] == 'last-generated-id' then
            generated = info[i + 1]
        elseif info[i] == 'max-deleted-entry-id' then
            deleted = info[i + 1]
        elseif info[i] == 'entries-added' then
            added = info[i + 1]
        end
    end
    return generated == message and (not deleted or deleted == message) and (not added or tonumber(added) == 1)
end

local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {'STALE'}
end
if kind ~= 'hash' then
    return {'RECORD'}
end
local state = field(root, 'state', 32)
if field(root, 'fanoutId', 32) ~= ARGV[1] or (state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN') then
    return {oversized and 'RECORD' or 'STALE'}
end
-- 已越过原生写入边界的批次保留自己的未决责任，不能从空收件推断允许重发。
if redis.call('HEXISTS', root, 'nativeDeliveryPendingCursor') == 1 then
    return {'UNSETTLED'}
end
-- 已出现独立提交或发布账时，使用对应原合同，不能把缺字段解释为可采用的原生记录。
for _, name in ipairs({'rootPrepareIntentDigest', 'beginIntentDigest', 'commitIntentDigest', 'shardPlanDigest',
        'deliveryPlanIntentDigest', 'deliveryRootProof', 'deliveryRootProofDigest', 'deliveryPendingIndex',
        'deliveryPendingDigest', 'cancelIntentDigest'}) do
    if redis.call('HEXISTS', root, name) == 1 then
        return {'CONTRACT'}
    end
end
local snapshot = field(root, 'snapshotPayload', 2097152)
local snapshotID = field(root, 'snapshotId', 32)
if not snapshot or #snapshot == 0 or not snapshotID or #snapshotID ~= 32 or not string.match(snapshotID, '^[0-9a-f]+$') then
    return {'RECORD'}
end
if #KEYS == 1 and #ARGV == 1 then
    return {'SNAPSHOT', snapshotID, snapshot}
end

local total, cursor, batch = integer(ARGV[11]), integer(ARGV[12]), integer(ARGV[13])
local drift, protocol, bodyLimit, totalLimit = integer(ARGV[14]), integer(ARGV[15]), integer(ARGV[16]), integer(ARGV[17])
if not total or total < 1 or total > 1024 or not cursor or cursor > total or not batch or batch < 1 or batch > 1024
        or not drift or not protocol or protocol < 1 or not bodyLimit or bodyLimit < 1 or not totalLimit or totalLimit < bodyLimit then
    return {'RECORD'}
end
local endCursor = math.min(total, cursor + batch)
local baseKeys, baseArgs = 6 + 2 * total, 23 + 2 * total
if (writing and (cursor == endCursor or #KEYS ~= baseKeys + endCursor - cursor or #ARGV ~= baseArgs + 9 + 3 * total))
        or (not writing and (#KEYS ~= baseKeys or #ARGV ~= baseArgs)) then
    return {'RECORD'}
end
local names = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard', 'schedulerQualifier',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal', 'deliveryCursor'}
for index, name in ipairs(names) do
    if field(root, name, #ARGV[index]) ~= ARGV[index] then
        return {oversized and 'RECORD' or 'STALE'}
    end
end
if snapshotID ~= ARGV[18] or snapshot ~= ARGV[19]
        or field(root, 'fanoutReceiptTimeoutMs', 16) ~= ARGV[20]
        or field(root, 'fanoutReceiptMaxRetries', 16) ~= ARGV[21]
        or field(root, 'failurePolicy', 32) ~= ARGV[22]
        or field(root, 'createDeadlineAt', 16) ~= ARGV[23] then
    return {oversized and 'RECORD' or 'STALE'}
end
local watch, completion, receipts = KEYS[2], KEYS[3], KEYS[4]
local ready, leases = KEYS[baseKeys - 1], KEYS[baseKeys]
local receiptType = redis.call('TYPE', receipts).ok
if redis.call('TYPE', watch).ok ~= 'zset' or redis.call('TYPE', completion).ok ~= 'stream'
        or (receiptType ~= 'zset' and receiptType ~= 'none') then
    return {'RECORD'}
end
for _, key in ipairs({ready, leases}) do
    local indexType = redis.call('TYPE', key).ok
    if indexType ~= 'zset' and indexType ~= 'none' then
        return {'RECORD'}
    end
end
local created = integer(field(root, 'createdAt', 16))
local committedText = field(root, 'committedAt', 16)
local committed = integer(committedText)
local creation = integer(field(root, 'createDeadlineAt', 16))
local nextWatch = integer(field(root, 'nextWatchAt', 16))
if not created or created <= 0 or not committed or committed < created or not creation or creation <= created
        or not nextWatch or nextWatch < committed or tonumber(redis.call('ZSCORE', watch, ARGV[1])) ~= nextWatch
        or field(root, 'createdShardCount', 16) ~= ARGV[11] or oversized then
    return {'RECORD'}
end
local stamp = redis.call('TIME')
-- Redis 与兼容后端可用不同标量类型返回 TIME；整数与范围本身才决定当前观察可用。
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000) or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'RECORD'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < committed or now > maximum then
    return {'RECORD'}
end
local event = nil
local events = redis.call('XRANGE', completion, committedText, string.format('%.0f', committed + math.min(drift, now - committed)), 'COUNT', 1025)
if #events > 1024 then
    return {'RECORD'}
end
for _, row in ipairs(events) do
    local values = row[2]
    if #values == 6 and values[1] == 'event' and values[2] == 'FANOUT_COMMITTED'
            and values[3] == 'fanoutId' and values[4] == ARGV[1] and values[5] == 'rootRunId' and values[6] == ARGV[2] then
        if event then
            return {'RECORD'}
        end
        event = row[1]
    end
end
if not event then
    return {'RECORD'}
end

-- runningPrefix 业务作用：由原目标的实际运行权及历史消息时序证明已领取的前缀，保留当前执行权。
-- 参数说明：
-- - shard：已经定位到原序号、来源和 epoch 的分片记录。
-- - coordinate：原物理序号。
-- - member：原根及序号对应的桶索引成员。
-- - receiver：由原冻结目标节点和启动代次组成的执行器。
-- - attempt：该原分片的当前执行尝试。
-- - messageAt：原消息 ID 的实际毫秒部分。
-- 返回：当前接收、owner、fence 和真实租约全部相符时为真。
local function runningPrefix(shard, coordinate, member, receiver, attempt, messageAt)
    local received = integer(field(shard, 'receivedAt', 16))
    local started = integer(field(shard, 'startedAt', 16))
    local token = integer(field(shard, 'attemptToken', 16))
    local fence = integer(field(root, 'fence:' .. coordinate, 16))
    local lease = integer(field(shard, 'leaseUntil', 16))
    -- 原领取先发布封闭的执行权，再卸载收件；旧租约、错误 owner 或并存 Ready 都不能代替旧消息。
    return attempt > 0 and attempt <= 2147483647 and received and received >= messageAt and received <= now
        and started and started >= received and started <= now and token and token >= attempt and fence == token
        and lease and lease > now and tonumber(redis.call('ZSCORE', leases, member)) == lease
        and not redis.call('ZSCORE', ready, member) and field(shard, 'receivedByExecutorId', #receiver) == receiver
        and field(shard, 'owner', #receiver) == receiver and not oversized
end

local rows, encodedBytes = {}, 0
for seq = 0, total - 1 do
    local shard, inbox = KEYS[5 + 2 * seq], KEYS[6 + 2 * seq]
    local coordinate = tostring(seq)
    if redis.call('TYPE', shard).ok ~= 'hash' then
        return {'RECORD'}
    end
    local revision = integer(field(shard, 'protocolVersion', 16))
    local shardState = field(shard, 'state', 32)
    local attempt = integer(field(shard, 'attempt', 16))
    local epoch = integer(field(shard, 'assignmentEpoch', 16))
    local count = integer(field(shard, 'assignmentCount', 16))
    local target = field(shard, 'targetNodeIdentity', 257)
    local startup = field(shard, 'targetStartupId', 128)
    local heartbeat = field(shard, 'targetHeartbeatRevision', 16)
    local origin = field(shard, 'originExecutorId', 386)
    local execution = ARGV[24 + seq]
    local runID = ARGV[24 + total + seq]
    if not revision or revision < 1 or revision > protocol or not attempt or not epoch or not count or not target or not startup
            or not integer(heartbeat) or not origin or #runID ~= 32 or not string.match(runID, '^[0-9a-f]+$')
            or field(shard, 'fanoutId', 32) ~= ARGV[1]
            or field(shard, 'rootRunId', 32) ~= ARGV[2] or field(shard, 'snapshotId', 32) ~= snapshotID
            or field(shard, 'schedulerQualifier', #ARGV[6]) ~= ARGV[6] or field(shard, 'workerName', #ARGV[7]) ~= ARGV[7]
            or field(shard, 'contractRevision', 16) ~= ARGV[8] or field(shard, 'schemaId', #ARGV[9]) ~= ARGV[9]
            or field(shard, 'wireCodec', #ARGV[10]) ~= ARGV[10] or field(shard, 'shardTotal', 16) ~= ARGV[11]
            or field(shard, 'seq', 16) ~= coordinate or field(shard, 'shardIndex', 16) ~= coordinate
            or field(shard, 'executionKey', #execution) ~= execution or oversized then
        return {'RECORD'}
    end
    local size = redis.call('HSTRLEN', shard, 'parameterPayload')
    if redis.call('HEXISTS', shard, 'parameterPayload') ~= 1 or size % 4 ~= 0 or size > bodyLimit or size > totalLimit - encodedBytes then
        return {'RECORD'}
    end
    encodedBytes = encodedBytes + size
    local message = field(shard, 'inboxMessageId', 41)
    local deadlineText = field(shard, 'receiptDeadlineAt', 16)
    local deadline = integer(deadlineText)
    local member = ARGV[1] .. ':' .. coordinate
    local score = tonumber(redis.call('ZSCORE', receipts, member))
    if seq < cursor then
        -- 只有已经完整写入原初始收件的范围可以作为连续前缀。分片改派有自己的后续投递证据。
        local messageAt = streamTime(message)
        if (shardState ~= 'AWAITING_RECEIPT' and shardState ~= 'RECEIVED' and shardState ~= 'RUNNING'
                and shardState ~= 'AWAITING_CAPABILITY' and shardState ~= 'SUCCEEDED' and shardState ~= 'FAILED'
                and shardState ~= 'SKIPPED' and shardState ~= 'DEAD' and shardState ~= 'CANCELLED')
                or epoch ~= 0 or count ~= 1 or not messageAt or messageAt < committed or messageAt > now
                or not deadline or deadline <= committed or deadline < messageAt or redis.call('TYPE', inbox).ok ~= 'stream'
                or (shardState == 'AWAITING_RECEIPT' and score ~= deadline)
                or (shardState ~= 'AWAITING_RECEIPT' and score) or oversized then
            return {'RECORD'}
        end
        local running = shardState == 'RUNNING' and runningPrefix(shard, coordinate, member, target .. ':' .. startup, attempt, messageAt)
        if shardState == 'RUNNING' and not running then
            return {'RECORD'}
        end
        local messages = redis.call('XRANGE', inbox, message, message, 'COUNT', 1)
        if #messages == 1 and messages[1][1] == message then
            local envelope = messages[1][2]
            if #envelope ~= 10 or envelope[1] ~= 'fanoutId' or envelope[2] ~= ARGV[1]
                    or envelope[3] ~= 'seq' or envelope[4] ~= coordinate or envelope[5] ~= 'assignmentEpoch' or envelope[6] ~= '0'
                    or envelope[7] ~= 'shardRunId' or envelope[8] ~= runID or envelope[9] ~= 'schedulerQualifier' or envelope[10] ~= ARGV[6] then
                return {'RECORD'}
            end
        else
            -- 原生 XDEL 保留 Stream 历史。当前持权和精确的原生成 ID 同时成立才接受原收件已卸载。
            if not running or #messages ~= 0 or not retiredInitialMessage(inbox, message) then
                return {'RECORD'}
            end
        end
        rows[seq + 1] = {coordinate, target, startup, heartbeat, execution, origin, runID}
    else
        -- 原目标只承接一个初始分片。已存在的 inbox 即使尚未登记消息，也可能是中断的首写。
        local inboxType = redis.call('TYPE', inbox).ok
        if message or deadlineText or score or oversized or inboxType == 'stream'
                or redis.call('ZSCORE', ready, member) or redis.call('ZSCORE', leases, member) then
            return {'UNSETTLED'}
        end
        if inboxType ~= 'none' or shardState ~= 'AWAITING_RECEIPT' or attempt ~= 0 or epoch ~= 0 or count ~= 1
                or field(shard, 'receiptRetryCount', 1) ~= '0' or field(shard, 'readyWakeupCount', 1) ~= '0' then
            return {'RECORD'}
        end
        rows[seq + 1] = {coordinate, target, startup, heartbeat, execution, origin}
    end
end
-- NATIVE_INITIAL_DELIVERY_WRITE
return {'OK', string.format('%.0f', now), committedText, string.format('%.0f', creation), event, tostring(endCursor), rows}
