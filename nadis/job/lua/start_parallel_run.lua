-- 固定延迟的补跑保留 MISFIRE 身份，派发时同样移除了调度成员。终态须按同修订且仍启用的
-- FIXED_DELAY 定义重挂后继，手工触发和其它调度类型的补跑均不能改写该锚点。
-- 业务作用：在既定来源内领取普通并行Run的持久attempt和fencing事实，原消息与索引随一次原子动作处理。
-- KEYS沿普通领取的11项顺序；ARGV前20项沿共同合同，第21项是冻结Worker身份。
-- 返回共同领取回执或IDENTITY_MISMATCH、STORAGE_MISMATCH、CLOCK_MISMATCH、LIMIT；本脚本不执行Handler。
local maxInteger = 9007199254740991
local failure

-- text 业务作用：限制本次裁决需要读取的控制字段，避免残缺或无界HASH扩大原子段。
-- 参数说明：
-- - key：本次固定同槽键。
-- - field：固定控制字段。
-- - limit：该字段的有限字节预算。
-- 返回：原文本或缺席nil；超限记录固定失败，不取回超限正文。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    local value = redis.call('HGET', key, field)
    if not value then
        return nil
    end
    return value
end

-- number 业务作用：只让共同精确整数参与租约、重排及单调fence裁决，拒绝有歧义的持久文本。
-- 参数说明：
-- - key：本次固定同槽HASH。
-- - field：固定数值字段或冻结任务的fence字段。
-- - absent：共同合同明确的缺席默认值。
-- 返回：精确整数，或本Run无租约空串对应的缺席默认值；其它非法文本记录STORAGE_MISMATCH，不能据此开启副作用。
local function number(key, field, absent)
    local value = text(key, field, 16)
    if not value then
        return absent
    end
    -- 已撤权或已完成的Run使用空串保存无租约；例外只属于本Run字段，同名任务的fence仍必须是规范计数。
    if key == KEYS[1] and field == 'leaseUntil' and value == '' then
        return absent
    end
    if value == '-1' and field == 'deletedRevision' then
        return -1
    end
    local result = tonumber(value)
    if (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) or not result or result > maxInteger then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    return result
end

if ARGV[6] ~= 'PARALLEL' or ARGV[11] ~= 'NORMAL' then
    return {'IDENTITY_MISMATCH'}
end
local expectedTypes = {'hash', 'zset', 'zset', 'hash', 'zset', 'hash', 'stream', 'stream', 'hash', 'zset', 'hash'}
local runType
-- 先核对所有固定写坐标，不能在发现可预测类型冲突前发布RUNNING、fence或终态。
for index, expected in ipairs(expectedTypes) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        runType = actual
    end
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
end
local state = redis.call('HGET', KEYS[1], 'state')
if runType == 'hash' then
    if not state then
        return {'STORAGE_MISMATCH'}
    end
    -- 并行入口没有串行槽交接职责；矛盾槽位不能借本调用静默释放或唤醒另一条队列。
    if redis.call('HGET', KEYS[4], ARGV[1]) == ARGV[2] then
        return {'STORAGE_MISMATCH'}
    end
    if text(KEYS[1], 'runId', 32) ~= ARGV[2]
            or text(KEYS[1], 'jobName', 128) ~= ARGV[1]
            or text(KEYS[1], 'workerName', 128) ~= ARGV[21] then
        if failure then
            return {failure}
        end
        return {'IDENTITY_MISMATCH'}
    end
end
local fields = {
    {'state', 32}, {'jobName', 128}, {'schedulerQualifier', 128}, {'schemaId', 1024},
    {'wireCodec', 8}, {'owner', 386}, {'triggerType', 32}
}
for _, field in ipairs(fields) do
    text(KEYS[1], field[1], field[2])
end
for _, field in ipairs({'state', 'scheduleType', 'schedulerQualifier'}) do
    text(KEYS[9], field, 128)
end
text(KEYS[11], 'namespaceState', 32)
local attempt = number(KEYS[1], 'attempt', 0)
local previous = number(KEYS[1], 'attemptToken', 0)
local lease = number(KEYS[1], 'leaseUntil', 0)
local protocol = number(KEYS[1], 'protocolVersion', 0)
number(KEYS[1], 'definitionRevision', 0)
number(KEYS[1], 'contractRevision', 0)
number(KEYS[1], 'logicalFireAt', 0)
number(KEYS[1], 'cancelRequestedAt', 0)
number(KEYS[9], 'definitionRevision', 0)
number(KEYS[9], 'deletedRevision', -1)
local interval = number(KEYS[9], 'intervalMs', 0)
if failure then
    return {failure}
end
-- 确定性终态可能承担固定延迟重排；其所需快照缺席时先拒绝，不能先终态化再在HSET中途失败。
local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
        and redis.call('HGET', KEYS[9], 'state') == 'ENABLED'
        and redis.call('HGET', KEYS[9], 'scheduleType') == 'FIXED_DELAY'
        and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[9], 'definitionRevision') then
    if not redis.call('HGET', KEYS[1], 'logicalFireAt') or interval <= 0 then
        return {'STORAGE_MISMATCH'}
    end
end
if attempt > 2147483647 then
    return {'LIMIT'}
end
-- 服务端一次时刻及所有可能的新截止须处于共同精确域，任何溢出都在控制状态发布前拒绝。
local stamp = redis.call('TIME')
local seconds = tonumber(stamp[1])
local micros = tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds) or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local checkedNow = seconds * 1000 + math.floor(micros / 1000)
if checkedNow <= 0 or checkedNow > maxInteger then
    return {'CLOCK_MISMATCH'}
end
for _, duration in ipairs({tonumber(ARGV[5]), tonumber(ARGV[8]), tonumber(ARGV[10]), tonumber(ARGV[20]), interval}) do
    if duration < 0 or duration > maxInteger - checkedNow then
        return {'CLOCK_MISMATCH'}
    end
end
if state == 'RUNNING' and redis.call('HGET', KEYS[1], 'owner') == ARGV[3] then
    -- 采用旧attempt也必须仍是本请求的来源与合同，不能绕过变更后的身份边界续起旧执行材料。
    local codec = redis.call('HGET', KEYS[1], 'wireCodec') or ''
    if redis.call('HGET', KEYS[1], 'jobName') ~= ARGV[1]
            or redis.call('HGET', KEYS[1], 'schedulerQualifier') ~= ARGV[19]
            or redis.call('HGET', KEYS[9], 'schedulerQualifier') ~= ARGV[19]
            or protocol > tonumber(ARGV[13])
            or redis.call('HGET', KEYS[1], 'definitionRevision') ~= ARGV[14]
            or redis.call('HGET', KEYS[1], 'contractRevision') ~= ARGV[15]
            or redis.call('HGET', KEYS[1], 'schemaId') ~= ARGV[16]
            or codec == '' or not string.find(',' .. ARGV[17] .. ',', ',' .. codec .. ',', 1, true) then
        return {'IDENTITY_MISMATCH'}
    end
    if attempt <= 0 or previous <= 0 or lease <= 0 then
        return {'STORAGE_MISMATCH'}
    end
    local currentFence = number(KEYS[6], ARGV[1], 0)
    if failure then
        return {failure}
    end
    -- 采用既有token也不能越过持久fence回退；其它并行Run可以把计数推进得更高，但不能低于本attempt。
    if currentFence < previous then
        return {'FENCING_REGRESSION'}
    end
end

if not state then
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    redis.call('XDEL', KEYS[7], ARGV[4])
    return {'NOT_FOUND'}
end
local now = checkedNow

-- finalize 业务作用：在同一原子段完成并行Run确定终态的索引、固定延迟与Completion责任。
-- 参数说明：
-- - terminalState：本分支已经确定并持久化的终态。
-- - resultCode：对应的共同终态归因。
-- 返回：完成原坐标的索引清理、同修订固定延迟重排、Completion、保留期和消息确认；运行时异常仍可能已写部分事实。
local function finalize(terminalState, resultCode)
    redis.call('ZREM', KEYS[2], ARGV[2])
    redis.call('ZREM', KEYS[3], ARGV[2])
    redis.call('ZREM', KEYS[5], ARGV[2])
    -- 确定性终态仍承担固定延迟的下一逻辑时刻，不能因执行未开始而让任务脱离调度。
    -- 固定延迟重排前必须复验定义未换代：Run 携带的 definitionRevision 与当前定义相等、
    -- 定义仍为 ENABLED 且仍声明 FIXED_DELAY。缺任一条件时，旧执行实例会取得新定义的调度写权，
    -- 把已改为 FIXED_RATE/CRON 的定义拉回旧固定延迟节奏，覆盖新修订已计算的调度时刻。
    local terminalTrigger = redis.call('HGET', KEYS[1], 'triggerType')
    if (terminalTrigger == 'FIXED_DELAY' or terminalTrigger == 'MISFIRE')
            and redis.call('HGET', KEYS[9], 'state') == 'ENABLED'
            and redis.call('HGET', KEYS[9], 'scheduleType') == 'FIXED_DELAY'
            and redis.call('HGET', KEYS[1], 'definitionRevision') == redis.call('HGET', KEYS[9], 'definitionRevision') then
        local nextFireAt = now + tonumber(redis.call('HGET', KEYS[9], 'intervalMs') or '0')
        redis.call('HSET', KEYS[9], 'lastFireAt', redis.call('HGET', KEYS[1], 'logicalFireAt'),
                'nextFireAt', nextFireAt)
        redis.call('ZADD', KEYS[10], nextFireAt, ARGV[1])
    end
    redis.call('XADD', KEYS[8], 'MAXLEN', '~', 100000, '*',
            'runId', ARGV[2], 'state', terminalState, 'resultCode', resultCode)
    redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[10]))
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    redis.call('XDEL', KEYS[7], ARGV[4])
end

-- 状态门禁先于一切会写记录或索引的业务门禁：终态是最终事实，迟到的重复消息不得改写它，
-- 也不得让暂停、来源、协议或合同门禁给终态 Run 写 nextVisibleAt、错误归因或第二条 Completion。
-- STALE只确认当前消费者看到的消息，保留Stream条目、Run及可见性索引。
if state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD' or state == 'SKIPPED' or state == 'CANCELLED' then
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    return {'STALE'}
end
if state == 'RUNNING' then
    if redis.call('HGET', KEYS[1], 'owner') == ARGV[3] then
        -- 只有仍在认领窗口内的同 owner 重复消息才能续租返回原 attempt/token。
        -- 租约已过 Redis 当前时间说明该执行器已自我失权，复活旧 token 会延后恢复裁决，
        -- 并在旧 Handler 未停净时打开同 token 的并行副作用窗口；过期一律交给恢复状态机。
        if tonumber(redis.call('HGET', KEYS[1], 'leaseUntil') or '0') <= now then
            redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
            return {'LEASE_EXPIRED'}
        end
        local leaseUntil = now + tonumber(ARGV[5])
        redis.call('HSET', KEYS[1], 'leaseUntil', leaseUntil)
        redis.call('ZADD', KEYS[2], leaseUntil, ARGV[2])
        redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
        redis.call('XDEL', KEYS[7], ARGV[4])
        return {'ADOPTED', redis.call('HGET', KEYS[1], 'attempt'), redis.call('HGET', KEYS[1], 'attemptToken'), string.format('%.0f', now), string.format('%.0f', leaseUntil)}
    end
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    return {'STALE'}
end
if state ~= 'QUEUED' then
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    return {'STALE'}
end

-- 来源复验先于暂停与合同校验：来源不一致是确定性隔离结论，不随任务暂停或恢复而改变，
-- 暂停期间也不应让串源记录按 DEFERRED 反复重投。必须同时核对定义与 Run 两端：
-- 只比 Run 时，错误生产者把 Run 字段填成本地值就能在定义仍声明别处时通过。
local runSource = redis.call('HGET', KEYS[1], 'schedulerQualifier') or ''
local definitionSource = redis.call('HGET', KEYS[9], 'schedulerQualifier') or ''
if runSource ~= ARGV[19] or definitionSource ~= ARGV[19] then
    -- 只有 QUEUED Run 才会走到这里被隔离终态；证据字段留给运维排查，Completion 进入统一告警通道
    redis.call('HSET', KEYS[1], 'state', 'FAILED', 'errorType', 'SOURCE_MISMATCH',
            'resultCode', 'SOURCE_MISMATCH', 'finishedAt', now,
            'observedSource', runSource, 'observedDefinitionSource', definitionSource)
    finalize('FAILED', 'SOURCE_MISMATCH')
    return {'SOURCE_MISMATCH'}
end

-- 删除 fence 先于暂停门禁：删除是确定性终局而暂停是可逆延后。DELETED 定义、或修订号不高于
-- deletedRevision 的 Run（删除后又以更高修订号重新登记的场景）都立即终态化，不再无限 DEFERRED 空转；
-- finalize 的固定延迟重排门禁要求定义 ENABLED 且修订号相等，两种情形都不满足，因删除终态化的
-- FIXED_DELAY Run 不会重新排程。
local jobState = redis.call('HGET', KEYS[9], 'state')
local deletedRevision = tonumber(redis.call('HGET', KEYS[9], 'deletedRevision') or '-1')
local runRevision = tonumber(redis.call('HGET', KEYS[1], 'definitionRevision') or '0')
if jobState == 'DELETED' or runRevision <= deletedRevision then
    redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'JOB_DELETED')
    finalize('CANCELLED', 'JOB_DELETED')
    return {'JOB_DELETED'}
end

local namespaceState = redis.call('HGET', KEYS[11], 'namespaceState') or 'ENABLED'
if jobState ~= 'ENABLED' or namespaceState ~= 'ENABLED' then
    -- 单任务或命名空间暂停只延后未开始 Run，当前消息确认后仍由 visible 索引保证恢复。
    -- RUNNING 的同 owner 重认领已在上方完成，暂停不会撤销已经取得的 attempt。
    local nextVisibleAt = now + tonumber(ARGV[20])
    redis.call('HSET', KEYS[1], 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[2])
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    redis.call('XDEL', KEYS[7], ARGV[4])
    return {'DEFERRED'}
end

if tonumber(redis.call('HGET', KEYS[1], 'protocolVersion') or '0') > tonumber(ARGV[13]) then
    -- 当前执行器不理解更高协议时不得启动 Handler，保留 Run 等待兼容节点。
    local nextVisibleAt = now + tonumber(ARGV[8])
    redis.call('HSET', KEYS[1], 'errorType', 'PROTOCOL_UNSUPPORTED', 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[2])
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    -- 当前消息已经被本执行器确定性拒绝，后续只由 visible 重建；保留已确认条目不会再被任何消费者处理。
    redis.call('XDEL', KEYS[7], ARGV[4])
    return {'PROTOCOL_UNSUPPORTED'}
end
local storedCodec = redis.call('HGET', KEYS[1], 'wireCodec') or ''
if redis.call('HGET', KEYS[1], 'jobName') ~= ARGV[1]
        or redis.call('HGET', KEYS[1], 'definitionRevision') ~= ARGV[14]
        or redis.call('HGET', KEYS[1], 'contractRevision') ~= ARGV[15]
        or redis.call('HGET', KEYS[1], 'schemaId') ~= ARGV[16]
        or not string.find(',' .. ARGV[17] .. ',', ',' .. storedCodec .. ',', 1, true) then
    -- 定义、合同、Schema 或 codec 任一不匹配都拒绝解码和执行，避免滚动发布期间使用错误语义。
    local nextVisibleAt = now + tonumber(ARGV[8])
    redis.call('HSET', KEYS[1], 'errorType', 'CONTRACT_MISMATCH', 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[2])
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    redis.call('XDEL', KEYS[7], ARGV[4])
    return {'CONFLICT'}
end

if redis.call('HGET', KEYS[1], 'cancelRequestedAt') then
    redis.call('HSET', KEYS[1], 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'CANCELLED')
    finalize('CANCELLED', 'CANCELLED')
    return {'CANCELLED'}
end

local fence = number(KEYS[6], ARGV[1], 0)
if failure then
    return {failure}
end
if fence >= maxInteger or attempt >= 2147483647 then
    return {'LIMIT'}
end
local previousToken = tonumber(redis.call('HGET', KEYS[1], 'attemptToken')) or 0
-- fence先单调递增再分配attempt；回退时可以消耗计数，但绝不能发布不高于历史token的新执行权。
local attemptToken = redis.call('HINCRBY', KEYS[6], ARGV[1], 1)
-- 新 token 不大于 Run 历史值意味着 fencing 权威发生回退，必须拒绝执行而不是继续写外部资源。
if attemptToken <= previousToken then
    local nextVisibleAt = now + tonumber(ARGV[8])
    redis.call('HSET', KEYS[1], 'errorType', 'FENCING_REGRESSION', 'nextVisibleAt', nextVisibleAt)
    redis.call('ZADD', KEYS[3], nextVisibleAt, ARGV[2])
    redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
    redis.call('XDEL', KEYS[7], ARGV[4])
    return {'FENCING_REGRESSION'}
end
local attempt = redis.call('HINCRBY', KEYS[1], 'attempt', 1)
local leaseUntil = now + tonumber(ARGV[5])
-- 持久新attempt成立后清除已经解除的推进异常，再发布租约索引，最后确认消息。
-- dispatchAttempts 只度量连续未取得执行权的消息重建；新的 attempt 已经成立，后续 RETRY/DEFER 从零计量。
redis.call('HDEL', KEYS[1], 'errorType')
-- 先保存可恢复的RUNNING与token，再更新索引并ACK；后续运行时异常仍按可能已写入处理。
redis.call('HSET', KEYS[1], 'state', 'RUNNING', 'owner', ARGV[3],
        'attemptToken', attemptToken, 'startedAt', now, 'leaseUntil', leaseUntil, 'dispatchAttempts', 0)
redis.call('ZADD', KEYS[2], leaseUntil, ARGV[2])
redis.call('ZREM', KEYS[3], ARGV[2])
redis.call('ZREM', KEYS[5], ARGV[2])
redis.call('XACK', KEYS[7], ARGV[9], ARGV[4])
redis.call('XDEL', KEYS[7], ARGV[4])
return {'STARTED', string.format('%.0f', attempt), string.format('%.0f', attemptToken), string.format('%.0f', now), string.format('%.0f', leaseUntil)}
