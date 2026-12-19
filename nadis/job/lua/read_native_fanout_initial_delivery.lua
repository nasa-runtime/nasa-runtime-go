-- 业务作用：只读取原生根的冻结成员、完整提交与待发窗口，核对已发前缀的真实收件。
-- KEYS：根、看门、完成流、收件索引，按序的分片与原 inbox、Ready、租约及受检的改派 inbox；读取快照仅需根。
-- ARGV：原根身份、范围、协议、预算、原快照、租约、物理坐标、冻结目标及本次额外声明的改派候选。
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
-- 返回：精确毫秒和规范序号文本，非规范或超界时为空。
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
    return millis, sequence
end

-- earlierStreamID 业务作用：按 Stream 实际顺序比较两条规范消息，保留同毫秒序号的完整精度。
-- 参数说明：
-- - first：待确认较早的完整消息 ID。
-- - second：待确认较晚的完整消息 ID。
-- 返回：两条 ID 规范且第一条严格早于第二条时为真。
local function earlierStreamID(first, second)
    local firstAt, firstIndex = streamTime(first)
    local secondAt, secondIndex = streamTime(second)
    return firstAt and secondAt and (firstAt < secondAt or (firstAt == secondAt and
        (#firstIndex < #secondIndex or (#firstIndex == #secondIndex and firstIndex < secondIndex))))
end

-- initialInboxHistory 业务作用：读取原收件流的生成和删除历史，区分旧首投与同节点当前代次。
-- 参数说明：
-- - inbox：原冻结目标的收件 Stream。
-- 返回：最后生成 ID、已删除的最高 ID 和加入计数，旧存储缺字段时保留为空。
local function initialInboxHistory(inbox)
    local info = redis.call('XINFO', 'STREAM', inbox)
    -- 部分兼容后端在 Lua 中只从 FULL 返回数组字段。当前最多核对一个有效消息及生成、删除元数据。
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
    return generated, deleted, added
end

-- retiredInitialMessage 业务作用：确认空的原 inbox 确实生成并卸载了当前分片的唯一首投 ID。
-- 参数说明：
-- - inbox：原冻结目标的收件 Stream。
-- 返回：一次生成且已卸载的消息 ID。仍有消息或生成历史不相符时为空。
local function retiredInitialMessage(inbox)
    if redis.call('XLEN', inbox) ~= 0 then
        return nil
    end
    local generated, deleted, added = initialInboxHistory(inbox)
    if generated and (not deleted or deleted == generated) and (not added or tonumber(added) == 1) then
        return generated
    end
    return nil
end

-- retiredClaimedMessage 业务作用：已全部发布的批次可与其它批次共用节点收件流，按本片保留的原 ID 核实实际卸载。
-- 参数说明：
-- - inbox：冻结目标节点在原桶中的收件流。
-- - message：原分片保留的首投消息 ID。
-- 返回：删除水位精确指向原消息且生成历史吻合时成立，不能以更高删除水位推断某条旧消息已经被领取。
local function retiredClaimedMessage(inbox, message)
    local generated, deleted, added = initialInboxHistory(inbox)
    return deleted == message and added and tonumber(added) and tonumber(added) > redis.call('XLEN', inbox)
        and (generated == message or earlierStreamID(message, generated))
end

-- replacedInitialMessage 业务作用：以同一 inbox 的原删除事实和当前唯一消息，确认一次已持久的新代次投递。
-- 参数说明：
-- - inbox：同一稳定节点对应的原收件 Stream。
-- - current：新代次在其分片记录登记的实际消息 ID。
-- 返回：先于当前消息且实际已删除的原始首投 ID，历史超出范围或当前定位不符时为空。
local function replacedInitialMessage(inbox, current)
    if redis.call('XLEN', inbox) ~= 1 then
        return nil
    end
    local generated, deleted, added = initialInboxHistory(inbox)
    if generated ~= current or tonumber(added) ~= 2 then
        return nil
    end
    -- 新旧两条必须来自同一 Stream 的真实递进，对应已经退出的首投和当前仍待收件的代次。
    if earlierStreamID(deleted, current) then
        return deleted
    end
    return nil
end

-- claimedReplacementHistory 业务作用：确认同一稳定节点第一次换代的当前消息已经由真实领取卸载。
-- 参数说明：
-- - inbox：原节点与新代次共用的 Stream。
-- - current：当前正代次保存的消息 ID。
-- 返回：恰好一次原首投和一次当前发送都已退出且当前是最后生成、删除记录时为真。
local function claimedReplacementHistory(inbox, current)
    if redis.call('XLEN', inbox) ~= 0 then
        return false
    end
    local generated, deleted, added = initialInboxHistory(inbox)
    -- 当前 XDEL 会覆盖较早的删除坐标。只在两条实际加入和同一当前删除记录都可核实时采用这段历史。
    return generated == current and deleted == current and tonumber(added) == 2
end

-- alternateInboxRejection 业务作用：区分跨节点新 inbox 尚未发布和已经建立唯一当前收件，避免猜测部分投递。
-- 参数说明：
-- - inbox：从受检新目标派生并在原桶声明的收件 Stream。
-- - message：当前分片保存的消息定位，尚未发布时为假。
-- - executed：当前代次进入执行或已退出，后续还须复验它的 fence 与索引。
-- 返回：明确拒绝，或空值及当前消息已经卸载的标志。
local function alternateInboxRejection(inbox, message, executed)
    local kind = redis.call('TYPE', inbox).ok
    if not message then
        -- 新目标有 Stream 却没有当前消息定位时可能已部分发送，保留本次改派的责任。
        if kind == 'none' then
            return nil
        end
        return kind == 'stream' and 'UNSETTLED' or 'RECORD'
    end
    if kind ~= 'stream' then
        return 'RECORD'
    end
    local remaining = redis.call('XLEN', inbox)
    if remaining > 1 or (remaining == 0 and not executed) then
        return 'RECORD'
    end
    local generated, deleted, added = initialInboxHistory(inbox)
    local expectedDeletion = remaining == 0 and message or '0-0'
    -- 独立新 Stream 只能对应这次换代；已经发生的 XDEL 仍须保留其精确消息坐标。
    if generated ~= message or (deleted and deleted ~= expectedDeletion) or (added and tonumber(added) ~= 1) then
        return 'RECORD'
    end
    return nil, remaining == 0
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
local leaseMillis = integer(ARGV[24])
if not total or total < 1 or total > 1024 or not cursor or cursor > total or not batch or batch < 1 or batch > 1024
        or not drift or not protocol or protocol < 1 or not bodyLimit or bodyLimit < 1 or not totalLimit or totalLimit < bodyLimit
        or not leaseMillis or leaseMillis <= 0 then
    return {'RECORD'}
end
local endCursor = math.min(total, cursor + batch)
local coordinateStart = 25
local originalKeys, originalArgs = 6 + 2 * total, coordinateStart - 1 + 5 * total
local routeCount = integer(ARGV[originalArgs + 1])
if not routeCount or routeCount > cursor then
    return {'RECORD'}
end
local routeStart = originalArgs + 2
local baseKeys, baseArgs = originalKeys + routeCount, originalArgs + 1 + 5 * routeCount
if (writing and (cursor == endCursor or #KEYS ~= baseKeys + endCursor - cursor or #ARGV ~= baseArgs + 9))
        or (not writing and (#KEYS ~= baseKeys or #ARGV ~= baseArgs)) then
    return {'RECORD'}
end
local frozenNodes = {}
for seq = 0, total - 1 do
    frozenNodes[ARGV[coordinateStart + 2 * total + 3 * seq]] = seq
end
local routes, priorRoute = {}, -1
for offset = 0, routeCount - 1 do
    local position = routeStart + 5 * offset
    local seq = integer(ARGV[position])
    if not seq or seq <= priorRoute or seq >= cursor or ARGV[position + 1] ~= '1'
            or ARGV[position + 2] == ARGV[coordinateStart + 2 * total + 3 * seq] then
        return {'RECORD'}
    end
    routes[seq] = {position, KEYS[originalKeys + 1 + offset]}
    priorRoute = seq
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
local ready, leases = KEYS[originalKeys - 1], KEYS[originalKeys]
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

-- 部分后端在等待同槽执行前固定 TIME，刚刚完成的兄弟分片可能比本次采样晚。
-- 仅完整首投后的历史领取和结算可在已配置的时钟偏差内对账。真实租约、等待截止、接收与新执行仍使用原始 TIME。
local historyLimit = now
if not writing and cursor == total then
    historyLimit = now + math.min(drift, maximum - now)
end

-- claimedPrefix 业务作用：由原目标的接收、领取和持久 fence 识别已经执行的原代次。
-- 参数说明：
-- - shard：已经定位到原序号、来源和 epoch 的分片记录。
-- - coordinate：原物理序号。
-- - receiver：由原冻结目标节点和启动代次组成的执行器。
-- - attempt：该原分片的当前执行尝试。
-- - messageAt：原消息 ID 的实际毫秒部分。
-- 返回：原执行开始时刻；接收、尝试或 fence 不相符时为空。
local function claimedPrefix(shard, coordinate, receiver, attempt, messageAt)
    local received = integer(field(shard, 'receivedAt', 16))
    local started = integer(field(shard, 'startedAt', 16))
    local token = integer(field(shard, 'attemptToken', 16))
    local fence = integer(field(root, 'fence:' .. coordinate, 16))
    if attempt > 0 and attempt <= 2147483647 and received and received >= messageAt and received <= historyLimit
        and started and started >= received and started <= historyLimit and token and token >= attempt and fence == token
        and field(shard, 'receivedByExecutorId', #receiver) == receiver and not oversized then
        return started
    end
    return nil
end

local outcomes = {
    SUCCEEDED = {counter = 'successCount', codes = {SUCCESS = true}},
    FAILED = {counter = 'failedCount', codes = {FAIL_PERMANENT = true, TIMEOUT = true}},
    DEAD = {counter = 'deadCount', codes = {RETRY = true, LEASE_EXPIRED = true}},
    SKIPPED = {counter = 'skippedCount', codes = {SKIPPED = true}},
    CANCELLED = {counter = 'cancelledCount', codes = {CANCELLED = true}},
}

-- settledPrefix 业务作用：确认同代次已释放执行权且进入原生重试或终态，供剩余首投沿原游标推进。
-- 参数说明：
-- - shard：已经核对身份和原收件的物理分片。
-- - state：当前分片状态。
-- - member：用于核对 Ready 与租约的原索引成员。
-- - attempt：已经持久发布的执行次数。
-- - started：由真实接收和 fence 证明的开始时刻，未领取时为空。
-- - messageAt：原首投消息毫秒。
-- 返回：当前退权和结果类别一致时为真，存在旧 owner 或冲突索引时拒绝。
local function settledPrefix(shard, state, member, attempt, started, messageAt)
    -- 已完成或退权的分片不得保留旧执行权，Ready 只能承接仍未结束的重试。
    if (attempt > 0 and not started) or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 0) ~= ''
            or redis.call('ZSCORE', leases, member) then
        return false
    end
    local code = field(shard, 'resultCode', 16)
    local reason = field(shard, 'errorType', 128)
    local summary = redis.call('HEXISTS', shard, 'resultSummary') == 1
    local readyScore = redis.call('ZSCORE', ready, member)
    if oversized or (summary and redis.call('HSTRLEN', shard, 'resultSummary') > 16777216) then
        return false
    end
    if state == 'RECEIVED' then
        local visible = integer(field(shard, 'startVisibleAt', 16))
        local retry = code == 'RETRY' and summary and (not reason or reason == 'LEASE_EXPIRED' and attempt > 1)
        local expired = reason == 'LEASE_EXPIRED' and not code and not summary
        return started and visible and visible >= started and tonumber(readyScore) == visible and (retry or expired) and not oversized
    end
    local finished = integer(field(shard, 'finishedAt', 16))
    local outcome = outcomes[state]
    local expired = state == 'DEAD' and code == 'LEASE_EXPIRED' and reason == 'LEASE_EXPIRED'
    return outcome and outcome.codes[code] and not readyScore and finished and finished <= historyLimit
        and finished >= (started or messageAt) and (summary or expired)
        and (started or state == 'SKIPPED' or state == 'CANCELLED') and not oversized
end

-- retiredInitialAssignment 业务作用：核对已撤销的原分配及尚未开放新收件的事实。
-- 参数说明：
-- - shard：仍绑定原 seq 与稳定节点的分片。
-- - coordinate：对应原根 fence 字段的分片序号。
-- - member：待核对的原桶索引成员。
-- - attempt：也可能存在的历史执行次数。
-- - messageAt：唯一首投消息从原 Stream 恢复的毫秒。
-- - receivedCurrent：当前新分配已持久接收时由当前 Ready 合同单独核对接收字段。
-- 返回：可信的历史领取时刻，未执行过时为零。旧执行权未退出或历史不一致时为空。
local function retiredInitialAssignment(shard, coordinate, member, attempt, messageAt, receivedCurrent)
    if ARGV[22] ~= 'REASSIGN_ON_FAILURE' or attempt > 2147483647
            or redis.call('ZSCORE', leases, member) then
        return nil
    end
    -- 新代次接收不继承旧执行权，当前执行权仍须由领取入口重新建立。
    for _, name in ipairs({'owner', 'attemptToken', 'leaseUntil'}) do
        if field(shard, name, 0) ~= '' then
            return nil
        end
    end
    if not receivedCurrent then
        if redis.call('ZSCORE', ready, member) then
            return nil
        end
        for _, name in ipairs({'receivedByExecutorId', 'receivedAt', 'startVisibleAt'}) do
            if field(shard, name, 0) ~= '' then
                return nil
            end
        end
        for _, name in ipairs({'capacityDeferredAt', 'capacityRouteCount', 'capacityRouteBlockedAt'}) do
            if redis.call('HEXISTS', shard, name) == 1 then
                return nil
            end
        end
    end
    local fence = integer(field(root, 'fence:' .. coordinate, 16))
    local started = integer(field(shard, 'startedAt', 16))
    if not oversized and attempt == 0 and redis.call('HEXISTS', shard, 'startedAt') == 0
            and redis.call('HEXISTS', root, 'fence:' .. coordinate) == 0 then
        return 0
    end
    if not oversized and attempt > 0 and fence and fence >= attempt and started and started >= messageAt and started <= now then
        return started
    end
    return nil
end

-- receivedReplacement 业务作用：核对新代次真实收件与当前 Ready，保持旧领取事实只作历史。
-- 参数说明：
-- - shard：原目标已重新分配且仍未开始的分片。
-- - member：当前 Ready 索引成员。
-- - receiver：当前目标节点与新启动标识组成的执行器。
-- - publishedAt：当前代次实际消息时刻。
-- - previousStart：旧执行开始时刻或未执行时的零值。
-- 返回：实际接收者、接收因果和当前 Ready 一致时为真。
local function receivedReplacement(shard, member, receiver, publishedAt, previousStart)
    local received = integer(field(shard, 'receivedAt', 16))
    local visible = integer(field(shard, 'startVisibleAt', 16))
    local capacityText = field(shard, 'capacityDeferredAt', 16)
    local capacityAt = integer(capacityText)
    -- 新代次已经撤销 receipt，但仍由本目标的真实 Ready 负责；旧 attempt 和容量观测不能替代当前索引。
    return received and received >= publishedAt and received >= previousStart and received <= now
        and visible and visible >= received and tonumber(redis.call('ZSCORE', ready, member)) == visible
        and field(shard, 'receivedByExecutorId', #receiver) == receiver
        and (not capacityText or (capacityAt and capacityAt >= received and capacityAt <= now and visible >= capacityAt))
        and not oversized
end

-- nativeAlternateRoutes 业务作用：从有界已发范围采集当前改派坐标，供 Go 声明对应的 Cluster 键。
-- 参数说明: 无。
-- 返回：按原序号列出的路由候选及已读坐标；缺字段或越界时为空，候选本身不能授权投递。
local function nativeAlternateRoutes()
    local candidates, projection = {}, {}
    for seq = 0, cursor - 1 do
        local key = KEYS[5 + 2 * seq]
        if redis.call('TYPE', key).ok ~= 'hash' then
            return nil
        end
        local epoch = field(key, 'assignmentEpoch', 16)
        local target = field(key, 'targetNodeIdentity', 257)
        if not epoch or not target then
            return nil
        end
        projection[seq] = {epoch, target}
        if epoch == '1' and target and target ~= ARGV[coordinateStart + 2 * total + 3 * seq] then
            local startup = field(key, 'targetStartupId', 128)
            local heartbeat = field(key, 'targetHeartbeatRevision', 16)
            if not startup or not heartbeat then
                return nil
            end
            candidates[#candidates + 1] = {tostring(seq), epoch, target, startup, heartbeat}
        end
    end
    if oversized then
        return nil
    end
    return candidates, projection
end

-- sharedPendingInboxRejection 业务作用：复验已声明目标的 inbox 仅保存冻结兄弟分片自己的原生历史。
-- 参数说明：
-- - inbox：同一稳定节点共享的物理 Stream。
-- - targetPosition：该节点在原快照中承接的兄弟分片序号。
-- 返回：现有历史只属于冻结兄弟时为空，发现不完整收件或原记录不足时返回拒绝。
local function sharedPendingInboxRejection(inbox, targetPosition)
    if targetPosition >= cursor then
        return alternateInboxRejection(inbox, false, false)
    end
    local own = KEYS[5 + 2 * targetPosition]
    if redis.call('TYPE', own).ok ~= 'hash' or field(own, 'assignmentEpoch', 16) ~= '0'
            or redis.call('TYPE', inbox).ok ~= 'stream' then
        return 'RECORD'
    end
    local message = field(own, 'inboxMessageId', 41)
    if not streamTime(message) or oversized then
        return 'RECORD'
    end
    local generated, deleted, added = initialInboxHistory(inbox)
    local remaining = redis.call('XLEN', inbox)
    -- 目标原分片的信封和领取历史由其自己的原序复验。额外的生成记录可能属于尚未登记的新代次。
    if remaining > 1 or generated ~= message or (added and tonumber(added) ~= 1) then
        return 'UNSETTLED'
    end
    if deleted and deleted ~= (remaining == 0 and message or '0-0') then
        return 'RECORD'
    end
    return nil
end

-- sharedPublishedInbox 业务作用：确认同一冻结目标 inbox 中不同分片的实际发布与卸载历史。
-- 参数说明：
-- - inbox：同一稳定节点的已声明共享 Stream。
-- - targetPosition：该节点原本承接的分片序号。
-- - currentMessage：改派分片的新代次消息定位，可保留其已实际卸载历史。
-- 返回：区分当前改派与原兄弟的物理证据，历史数量、坐标或内容缺席不相符时整体拒绝。
local function sharedPublishedInbox(inbox, targetPosition, currentMessage)
    if not streamTime(currentMessage) then
        return nil
    end
    if targetPosition >= cursor then
        -- 原兄弟尚未首投，当前 Stream 只能属于已核对的改派，是否真实领取由本序进一步裁决。
        local rejection, removed = alternateInboxRejection(inbox, currentMessage, true)
        if rejection then
            return nil
        end
        return {current = currentMessage, currentRemoved = removed}
    end
    local own = KEYS[5 + 2 * targetPosition]
    if redis.call('TYPE', own).ok ~= 'hash' or field(own, 'assignmentEpoch', 16) ~= '0'
            or redis.call('TYPE', inbox).ok ~= 'stream' then
        return nil
    end
    local original = field(own, 'inboxMessageId', 41)
    if not streamTime(original) or original == currentMessage or oversized then
        return nil
    end
    local originals = redis.call('XRANGE', inbox, original, original, 'COUNT', 1)
    local replacements = redis.call('XRANGE', inbox, currentMessage, currentMessage, 'COUNT', 1)
    if redis.call('XLEN', inbox) ~= #originals + #replacements then
        return nil
    end
    local generated, deleted, added = initialInboxHistory(inbox)
    local latest = earlierStreamID(original, currentMessage) and currentMessage or original
    local originalRemoved = #originals == 0
    local currentRemoved = #replacements == 0
    local expectedDeletion = '0-0'
    if originalRemoved and currentRemoved then
        expectedDeletion = latest
    elseif originalRemoved then
        expectedDeletion = original
    elseif currentRemoved then
        expectedDeletion = currentMessage
    end
    -- 两次加入且无额外记录才能区分共享 Stream 的两项责任。每个分片在本序另证实际持权或已退出。
    if generated ~= latest or deleted ~= expectedDeletion or tonumber(added) ~= 2 then
        return nil
    end
    return {
        current = currentMessage,
        currentRemoved = currentRemoved,
        original = original,
        originalRemoved = originalRemoved,
    }
end

-- expiredInitialTarget 业务作用：确认真实退权已经成对唤醒看门，允许其它分片继续原首投。
-- 参数说明：
-- - shard：保留原接收和执行坐标的等待能力分片。
-- - member：原分片在桶内索引的成员。
-- - started：经过原接收与 fence 复验的领取时刻。
-- 返回：过期 watch 与完整退权均成立时为真，原片的后继目标仍由能力入口裁决。
local function expiredInitialTarget(shard, member, started)
    local received = integer(field(shard, 'receivedAt', 16))
    local visible = integer(field(shard, 'startVisibleAt', 16))
    -- 配对看门须能解释已退出的租约。残留权威或正在撤权的账不能证明分片可以留给后继协调。
    return ARGV[22] == 'REASSIGN_ON_FAILURE' and started and received and visible and visible >= received
        and started <= maximum - leaseMillis and now >= started + leaseMillis and nextWatch >= started + leaseMillis
        and field(shard, 'owner', 0) == '' and field(shard, 'leaseUntil', 0) == ''
        and not redis.call('ZSCORE', ready, member) and not redis.call('ZSCORE', leases, member)
        and redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 0
        and redis.call('HEXISTS', shard, 'cancelRequestedAt') == 0 and not oversized
end

local projection
if routeCount == 0 then
    local candidates
    candidates, projection = nativeAlternateRoutes()
    if not candidates then
        return {'RECORD'}
    end
    if #candidates > 0 then
        -- 先发现全部跨节点目标，再解释原分片消息；共享目标的原序可能早于改派分片。
        if writing then
            return {'STALE'}
        end
        return {'ROUTES', candidates}
    end
end
local sharedPublications = {}
for seq, route in pairs(routes) do
    local position, inbox = route[1], route[2]
    local siblingPosition = frozenNodes[ARGV[position + 2]]
    if siblingPosition then
        local shard = KEYS[5 + 2 * seq]
        if redis.call('TYPE', shard).ok ~= 'hash' or field(shard, 'assignmentEpoch', 16) ~= ARGV[position + 1]
                or field(shard, 'targetNodeIdentity', 257) ~= ARGV[position + 2]
                or field(shard, 'targetStartupId', 128) ~= ARGV[position + 3]
                or field(shard, 'targetHeartbeatRevision', 16) ~= ARGV[position + 4] then
            return {'STALE'}
        end
        local message = field(shard, 'inboxMessageId', 41)
        if message and message ~= '' then
            if sharedPublications[siblingPosition] then
                return {'RECORD'}
            end
            local proof = sharedPublishedInbox(inbox, siblingPosition, message)
            if not proof then
                return {'RECORD'}
            end
            proof.source = seq
            sharedPublications[siblingPosition] = proof
        end
    end
end

local rows, encodedBytes, usedRoutes = {}, 0, 0
local terminalCounts = {}
for seq = 0, total - 1 do
    local shard, inbox = KEYS[5 + 2 * seq], KEYS[6 + 2 * seq]
    local coordinate = tostring(seq)
    if redis.call('TYPE', shard).ok ~= 'hash' then
        return {'RECORD'}
    end
    local revision = integer(field(shard, 'protocolVersion', 16))
    local shardState = field(shard, 'state', 32)
    local attempt = integer(field(shard, 'attempt', 16))
    local projected = projection and projection[seq]
    local epoch = integer(projected and projected[1] or field(shard, 'assignmentEpoch', 16))
    local count = integer(field(shard, 'assignmentCount', 16))
    local target = projected and projected[2] or field(shard, 'targetNodeIdentity', 257)
    local startup = field(shard, 'targetStartupId', 128)
    local heartbeat = field(shard, 'targetHeartbeatRevision', 16)
    local origin = field(shard, 'originExecutorId', 386)
    local execution = ARGV[coordinateStart + seq]
    local runID = ARGV[coordinateStart + total + seq]
    local frozen = coordinateStart + 2 * total + 3 * seq
    local initialTarget, initialStartup, initialHeartbeat = ARGV[frozen], ARGV[frozen + 1], ARGV[frozen + 2]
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
    local terminal = outcomes[shardState]
    local sameNodeReplacement = seq < cursor and epoch > 0 and count == 1 and ARGV[22] == 'REASSIGN_ON_FAILURE'
        and (shardState == 'AWAITING_RECEIPT' or shardState == 'RECEIVED' or shardState == 'RUNNING' or terminal)
        and target == initialTarget and string.match(startup, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$') and integer(heartbeat) > 0
        and (startup ~= initialStartup or integer(heartbeat) > integer(initialHeartbeat))
    local alternate = seq < cursor and epoch == 1 and count == 2 and ARGV[22] == 'REASSIGN_ON_FAILURE'
        and (shardState == 'AWAITING_RECEIPT' or shardState == 'RECEIVED' or shardState == 'RUNNING' or terminal)
        and target ~= initialTarget and integer(heartbeat) > 0
    local route = routes[seq]
    if route then
        local position = route[1]
        -- 改派候选由原桶提供，目标变化后旧候选的 inbox 不能作为当前待发证据。
        if not alternate or target ~= ARGV[position + 2] or startup ~= ARGV[position + 3] or heartbeat ~= ARGV[position + 4] then
            return {'STALE'}
        end
        usedRoutes = usedRoutes + 1
    elseif alternate then
        return {'STALE'}
    end
    -- 当前目标更替只用于核对旧首投，待发原序号必须严格保持冻结目标和原分配代次。
    if not sameNodeReplacement and not alternate
            and (epoch ~= 0 or target ~= initialTarget or startup ~= initialStartup or heartbeat ~= initialHeartbeat) then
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
    local receiptScore = redis.call('ZSCORE', receipts, member)
    local shared = sharedPublications[seq]
    if seq < cursor then
        -- 只有已经完整写入原初始收件的范围可以作为连续前缀。分片改派有自己的后续投递证据。
        if redis.call('TYPE', inbox).ok ~= 'stream' then
            return {'RECORD'}
        end
        local unavailable = shardState == 'AWAITING_CAPABILITY' and field(shard, 'errorType', 128)
        local withdrawn = unavailable == 'NO_CAPABLE_EXECUTOR'
        local expired = unavailable == 'LEASE_EXPIRED'
        local retired = withdrawn or sameNodeReplacement or alternate
        local replacement = (sameNodeReplacement or alternate) and message and message ~= ''
        local receivedCurrent = (sameNodeReplacement or alternate) and shardState == 'RECEIVED'
            and field(shard, 'attemptToken', 16) == ''
        local executedCurrent = (sameNodeReplacement or alternate) and (shardState == 'RUNNING' or terminal
            or (shardState == 'RECEIVED' and not receivedCurrent))
        local hasPublication = not retired or replacement
        local publicationInbox = inbox
        local observedMessage = message
        local historyClaimed = replacement and sameNodeReplacement and executedCurrent and epoch == 1
            and claimedReplacementHistory(inbox, message)
        if alternate then
            publicationInbox = route[2]
            local siblingPosition = frozenNodes[target]
            local rejection, removed
            if siblingPosition then
                if replacement then
                    local proof = sharedPublications[siblingPosition]
                    if not proof or proof.source ~= seq or proof.current ~= message then
                        return {'RECORD'}
                    end
                    removed = proof.currentRemoved
                else
                    rejection = sharedPendingInboxRejection(publicationInbox, siblingPosition)
                end
            else
                rejection, removed = alternateInboxRejection(publicationInbox, replacement and message, executedCurrent)
            end
            if rejection then
                return {rejection}
            end
            historyClaimed = removed
            -- 新目标和原节点的 Stream 独立，必须分别证实原撤销与当前收件。
            observedMessage = retiredInitialMessage(inbox)
        elseif replacement then
            if not historyClaimed then
                observedMessage = replacedInitialMessage(inbox, message)
            end
        elseif retired then
            -- 原生撤目标及同节点新代次都会清除旧消息定位，原 inbox 的唯一生成与删除事实仍能证明原首投已经发生。
            observedMessage = retiredInitialMessage(inbox)
        end
        local messageAt = streamTime(observedMessage)
        local publishedAt = hasPublication and streamTime(message)
        if (shardState ~= 'AWAITING_RECEIPT' and shardState ~= 'RECEIVED' and shardState ~= 'RUNNING'
                and shardState ~= 'AWAITING_CAPABILITY' and shardState ~= 'SUCCEEDED' and shardState ~= 'FAILED'
                and shardState ~= 'SKIPPED' and shardState ~= 'DEAD' and shardState ~= 'CANCELLED')
                or (count ~= 1 and not alternate) or not messageAt or messageAt < committed or messageAt > now
                or ((receivedCurrent or executedCurrent) and not replacement)
                or (hasPublication and (not publishedAt or publishedAt < messageAt or publishedAt > now
                    or not deadline or deadline <= committed or deadline < publishedAt))
                or (not hasPublication and (message ~= '' or deadlineText ~= ''))
                or (shardState == 'AWAITING_RECEIPT' and hasPublication and tonumber(receiptScore) ~= deadline)
                or ((shardState ~= 'AWAITING_RECEIPT' or not hasPublication) and receiptScore) or oversized then
            return {'RECORD'}
        end
        local receiver = target .. ':' .. startup
        if retired and not executedCurrent then
            local previousStart = retiredInitialAssignment(shard, coordinate, member, attempt, messageAt, receivedCurrent)
            if not previousStart or (receivedCurrent and not receivedReplacement(shard, member, receiver, publishedAt, previousStart)) then
                return {'RECORD'}
            end
        end
        if sameNodeReplacement or alternate then
            local retries = integer(field(shard, 'receiptRetryCount', 16))
            local wakeups = integer(field(shard, 'readyWakeupCount', 16))
            if not retries or retries > integer(ARGV[21]) or (not replacement and retries ~= 0)
                    or not wakeups or wakeups > 2147483647 or (not receivedCurrent and not executedCurrent and wakeups ~= 0)
                    or oversized then
                return {'RECORD'}
            end
        end
        local started = (not retired or executedCurrent) and attempt > 0
            and claimedPrefix(shard, coordinate, receiver, attempt, publishedAt)
        -- 正代次退出后仍须证明这次领取真实发生，原接收或旧令牌不能替代当前执行历史。
        if executedCurrent and not started then
            return {'RECORD'}
        end
        if expired then
            if not expiredInitialTarget(shard, member, started) then
                return {'RECORD'}
            end
        elseif shardState == 'RUNNING' then
            local lease = integer(field(shard, 'leaseUntil', 16))
            -- 原领取先发布执行权再卸载收件，当前租约与原分片 fence 都成立才能继续其兄弟分片。
            if not started or not lease or lease <= now or tonumber(redis.call('ZSCORE', leases, member)) ~= lease
                    or redis.call('ZSCORE', ready, member) or field(shard, 'owner', #receiver) ~= receiver or oversized then
                return {'RECORD'}
            end
        elseif terminal or (shardState == 'RECEIVED' and not receivedCurrent and attempt > 0) then
            if not settledPrefix(shard, shardState, member, attempt, started, messageAt) then
                return {'RECORD'}
            end
            if terminal then
                local name = terminal.counter
                terminalCounts[name] = (terminalCounts[name] or 0) + 1
            end
        end
        if hasPublication then
            local messages = redis.call('XRANGE', publicationInbox, message, message, 'COUNT', 1)
            if #messages == 1 and messages[1][1] == message then
                local envelope = messages[1][2]
                local currentEpoch = string.format('%.0f', epoch)
                if #envelope ~= 10 or envelope[1] ~= 'fanoutId' or envelope[2] ~= ARGV[1]
                        or envelope[3] ~= 'seq' or envelope[4] ~= coordinate
                        or envelope[5] ~= 'assignmentEpoch' or envelope[6] ~= currentEpoch
                        or envelope[7] ~= 'shardRunId' or envelope[8] ~= runID or envelope[9] ~= 'schedulerQualifier' or envelope[10] ~= ARGV[6] then
                    return {'RECORD'}
                end
            else
                -- 卸载的旧正文由实际领取和当前状态共同作证，不能借历史重新开放该分片的执行权。
                local executed = started and (shardState == 'RUNNING' or shardState == 'RECEIVED' or terminal or expired)
                local sharedRemoval = shared and shared.originalRemoved and shared.original == message
                -- 原消息 ID、接收人、开始时刻、fence 与当前租约或结算均已核实。只对完整首投的原代次使用精确删除证据。
                -- 仍待接收、改派或准备续投的记录不能靠另一批次留下的生成计数取得任何权威。
                local exactRemoval = executed and cursor == total and epoch == 0 and not shared
                    and retiredClaimedMessage(inbox, message)
                if not executed or #messages ~= 0 or (replacement and not historyClaimed)
                        or (not replacement and not sharedRemoval and not exactRemoval and retiredInitialMessage(inbox) ~= message) then
                    return {'RECORD'}
                end
            end
        end
        rows[seq + 1] = {coordinate, initialTarget, initialStartup, initialHeartbeat, execution, origin, runID}
    else
        -- 原目标只承接一个初始分片。已存在的 inbox 即使尚未登记消息，也可能是中断的首写。
        local inboxType = redis.call('TYPE', inbox).ok
        local sharedPending = shared and not shared.original and inboxType == 'stream'
        if message or deadlineText or receiptScore or oversized or (inboxType == 'stream' and not sharedPending)
                or redis.call('ZSCORE', ready, member) or redis.call('ZSCORE', leases, member) then
            return {'UNSETTLED'}
        end
        if (inboxType ~= 'none' and not sharedPending) or shardState ~= 'AWAITING_RECEIPT' or attempt ~= 0 or epoch ~= 0 or count ~= 1
                or field(shard, 'receiptRetryCount', 1) ~= '0' or field(shard, 'readyWakeupCount', 1) ~= '0' then
            return {'RECORD'}
        end
        rows[seq + 1] = {coordinate, target, startup, heartbeat, execution, origin}
    end
end
local terminalTotal = 0
for _, outcome in pairs(outcomes) do
    local count = terminalCounts[outcome.counter] or 0
    -- 按终态类别复核原根计数，半聚合或总和相同但类别错位均不能解锁兄弟分片。
    if integer(field(root, outcome.counter, 16)) ~= count then
        return {'RECORD'}
    end
    terminalTotal = terminalTotal + count
end
if usedRoutes ~= routeCount then
    return {'STALE'}
end
if terminalTotal >= total or oversized then
    return {'RECORD'}
end
-- NATIVE_INITIAL_DELIVERY_WRITE
return {'OK', string.format('%.0f', now), committedText, string.format('%.0f', creation), event, tostring(endCursor), rows}
