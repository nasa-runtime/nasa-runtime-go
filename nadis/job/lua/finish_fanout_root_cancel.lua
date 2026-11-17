-- 业务作用：沿原普通根等待或创建权威持久收尾取消结果，根终态先于串行槽释放及有界队首交接，完整后置最后确认。
-- KEYS为原六键及definition/fences/leases；ARGV为原十一参数、动作摘要、三十七项根控制材料、桶最终确认、完成流容量、期望结果、桶当前时刻、原剩余预算及明确来源状态。
-- 返回原四项前缀加保留期/事件/当前时刻/结果码，或确定拒绝；部分发布不补齐，持久终态不证明真实业务已经退出。
local maximum = 9007199254740991
local origin = ARGV[59]
if #KEYS ~= 9 or #ARGV ~= 59 or ARGV[4] ~= 'CANCELLED'
        or (origin ~= 'WAITING_CHILDREN' and origin ~= 'FANOUT_CREATING')
        or string.len(ARGV[12]) ~= 64 or not string.match(ARGV[12], '^[0-9a-f]+$') then
    return {'LIMIT'}
end

-- original 业务作用：按原根权威读取固定控制参数，收尾不能重新选择其它token、定义或创建及等待窗口。
-- 参数说明：
-- - index：原根控制材料的明确参数位置。
-- 返回：对应原文本，不读取Redis或推断当前权威。
local function original(index)
    return ARGV[index + 12]
end

-- clock 业务作用：限定本次原子控制时刻的共同精确整数，异常或回退不能生成完成或保留依据。
-- 参数说明: 无。
-- 返回：规范正纪元毫秒；非法返回nil，调用者在首写前拒绝。
local function clock()
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
        return nil
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    if now <= 0 or now > maximum then
        return nil
    end
    return now
end

local enteredAt = clock()
if not enteredAt then
    return {'CLOCK_MISMATCH'}
end

if ARGV[1] ~= original(1) or ARGV[2] ~= original(2) or ARGV[3] ~= original(3)
        or ARGV[8] ~= original(8) or ARGV[9] ~= original(9) or ARGV[11] ~= original(11)
        or (ARGV[55] ~= 'CANCELLED' and ARGV[55] ~= 'FAILED') then
    return {'IDENTITY_MISMATCH'}
end
local expectedTypes = {'hash', 'zset', 'hash', 'zset', 'zset', 'stream', 'hash', 'hash', 'zset'}
-- 所有共同写入坐标先检查类型与寿命，不能释放旧职责后才遇到已知坏索引或共享事件流。
for index, expected in ipairs(expectedTypes) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
    if (index == 1 or index == 7 or index == 8) and actual == 'none' then
        return {'STORAGE_MISMATCH'}
    end
    if index ~= 1 and actual ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local root = KEYS[1]
local failure
local used = 0

-- field 业务作用：限制普通根与定义的白名单控制读取，损坏正文不能扩张收尾工作。
-- 参数说明：
-- - key：本次已核对类型的固定HASH。
-- - name：固定控制字段或明确任务槽。
-- - limit：允许的独立字节数。
-- 返回：原文本或缺席nil；超独立或累计4MiB预算记录LIMIT，首写前拒绝。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：让等待、fence及保留时间只依赖共同精确整数，缺席或歧义文本不能恢复控制权威。
-- 参数说明：
-- - key：已确认类型的固定HASH。
-- - name：明确的数字字段。
-- - absent：仅显式允许初始缺席时使用的缺省值。
-- 返回：规范非负整数；deletedRevision另允许-1，leaseUntil仅显式给定缺省时允许空串，非法记录STORAGE_MISMATCH，不补字段。
local function number(key, name, absent)
    local text = field(key, name, 16)
    if (not text or name == 'leaseUntil' and text == '') and absent ~= nil then
        return absent
    end
    if name == 'deletedRevision' and text == '-1' then
        return -1
    end
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local state = field(root, 'state', 32)
if state ~= origin and state ~= ARGV[55] then
    return {failure or (origin == 'FANOUT_CREATING' and 'NOT_CREATING' or 'NOT_WAITING')}
end
local adopted = state == ARGV[55]
local codec = field(root, 'wireCodec', 8)
local protocol = number(root, 'protocolVersion', nil)
local token = field(root, 'attemptToken', 16)
local lease = number(root, 'leaseUntil', nil)
local currentRevision = number(KEYS[7], 'definitionRevision', nil)
local deletedRevision = number(KEYS[7], 'deletedRevision', -1)
local cancelled = number(root, 'cancelRequestedAt', 0)
local jobState = field(KEYS[7], 'state', 32)
local fence = number(KEYS[8], ARGV[8], nil)
if field(root, 'runId', 32) ~= ARGV[1] or field(root, 'jobName', 128) ~= ARGV[8]
        or field(root, 'workerName', 128) ~= original(28)
        or field(root, 'schedulerQualifier', 128) ~= original(29)
        or field(KEYS[7], 'schedulerQualifier', 128) ~= original(29)
        or field(KEYS[7], 'jobName', 128) ~= ARGV[8]
        or protocol <= 0 or protocol > tonumber(original(30))
        or field(root, 'definitionRevision', 16) ~= original(31)
        or field(root, 'contractRevision', 16) ~= original(32)
        or field(root, 'schemaId', 1024) ~= original(33) or not codec or codec == ''
        or not string.find(',' .. original(34) .. ',', ',' .. codec .. ',', 1, true) then
    return {failure or 'IDENTITY_MISMATCH'}
end
if number(root, 'attempt', nil) ~= tonumber(ARGV[3])
        or number(root, 'rootAttempt', nil) ~= tonumber(ARGV[3])
        or lease <= 0 or currentRevision < tonumber(original(31))
        or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED'
            and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
    return {failure or 'STORAGE_MISMATCH'}
end
-- 完成权已经移交，旧token历史与fence不能回退；创建保留原owner，等待态已经清空，任一状态均不能替换为另一执行器。
local expectedOwner = origin == 'FANOUT_CREATING' and original(20) or ''
if token ~= original(21) or field(root, 'owner', 386) ~= expectedOwner then
    return {failure or 'STALE_OWNER'}
end
if fence < tonumber(original(21)) then
    return {failure or 'FENCING_REGRESSION'}
end
local deadline = tonumber(original(13))
if not deadline or deadline <= 0 or deadline > maximum or not string.match(original(13), '^[1-9][0-9]*$') then
    return {'LIMIT'}
end
if field(root, 'fanoutId', 32) ~= ARGV[2] or field(root, 'snapshotId', 32) ~= original(23)
        or number(root, 'shardTotal', nil) ~= tonumber(original(24))
        or field(root, 'fanoutIntentDigest', 64) ~= original(36)
        or number(root, 'createDeadlineAt', nil) ~= tonumber(original(18)) then
    return {failure or 'INTENT_MISMATCH'}
end
if origin == 'WAITING_CHILDREN' then
    if field(root, 'fanoutWaitingIntentDigest', 64) ~= original(12)
            or field(root, 'fanoutCommitIntentDigest', 64) ~= original(16)
            or field(root, 'fanoutCommittedAt', 16) ~= original(14)
            or field(root, 'fanoutCompletionId', 41) ~= original(15)
            or number(root, 'waitDeadlineAt', nil) ~= deadline then
        return {failure or 'INTENT_MISMATCH'}
    end
else
    if original(13) ~= original(18) then
        return {'INTENT_MISMATCH'}
    end
    for _, index in ipairs({12, 14, 15, 16, 17}) do
        if original(index) ~= '' then
            return {'INTENT_MISMATCH'}
        end
    end
    -- 部分等待转换仍有独立发布责任，不能把创建态当作缺少几个等待字段后继续完成或补齐。
    for _, item in ipairs({
        {'fanoutWaitingIntentDigest', 64},
        {'fanoutCommitIntentDigest', 64},
        {'fanoutCommittedAt', 16},
        {'fanoutCompletionId', 41},
        {'waitDeadlineAt', 16}
    }) do
        if field(root, item[1], item[2]) ~= nil then
            return {failure or 'INTENT_MISMATCH'}
        end
    end
end
local waiting = redis.call('ZSCORE', KEYS[2], ARGV[1])
if (not adopted and tonumber(waiting) ~= deadline) or (adopted and waiting) then
    return {'STORAGE_MISMATCH'}
end
for _, index in ipairs({4, 5, 9}) do
    if redis.call('ZSCORE', KEYS[index], ARGV[1]) then
        return {'STORAGE_MISMATCH'}
    end
end
local occupied = field(KEYS[3], ARGV[8], 32)
if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {failure or 'IDENTITY_MISMATCH'}
end
local concurrency = original(35)
if concurrency == 'PARALLEL' then
    if occupied == ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
elseif concurrency == 'SERIAL_QUEUE' or concurrency == 'DISCARD_IF_RUNNING' then
    if (not adopted and occupied ~= ARGV[1]) or (adopted and occupied == ARGV[1]) then
        return {'STORAGE_MISMATCH'}
    end
else
    return {'IDENTITY_MISMATCH'}
end
local now = clock()
if not now or now < enteredAt then
    return {'CLOCK_MISMATCH'}
end
local drift, bucketNow = tonumber(original(37)), tonumber(ARGV[57])
local proofWindow = tonumber(ARGV[58])
if not proofWindow or proofWindow <= 0 or proofWindow > 30000 or proofWindow ~= math.floor(proofWindow) then
    return {'LIMIT'}
end
-- 两次RPC之间会经过真实时间，正向差值仍受原剩余调用预算约束；负向回退只允许明确时钟容差。
if now <= 0 or now > maximum or not bucketNow or bucketNow > maximum
        or (bucketNow > now and bucketNow - now > drift)
        or (now > bucketNow and now - bucketNow > drift + proofWindow)
        or (tonumber(ARGV[50]) > now and tonumber(ARGV[50]) - now > drift)
        or cancelled > now then
    return {'CLOCK_MISMATCH'}
end
local deleted = jobState == 'DELETED' or tonumber(original(31)) <= deletedRevision
-- 显式结果政策必须与当前删除及等待事实相容，不能在发送时静默替换已冻结的业务结果。
if (deleted and ARGV[5] ~= 'JOB_DELETED') or (not deleted and ARGV[5] == 'JOB_DELETED')
        or (ARGV[5] == 'WAIT_TIMEOUT' and (now < deadline or (cancelled > 0 and cancelled <= deadline)))
        or (ARGV[55] == 'FAILED') ~= (ARGV[5] == 'WAIT_TIMEOUT')
        or ARGV[56] ~= (ARGV[5] == 'JOB_DELETED' and 'JOB_DELETED' or 'CANCELLED') then
    return {'POLICY_MISMATCH'}
end
local names = {'fanoutRootCancelIntentDigest', 'fanoutRootCancelStartedAt', 'fanoutRootCancelCompletedDigest',
    'fanoutRootCancelCompletedAt', 'fanoutRootCancelEventId', 'fanoutRootCancelExpireAt'}
local values = {}
local present = 0
for index, name in ipairs(names) do
    values[index] = field(root, name, (index == 1 or index == 3) and 64 or (index == 5 and 41 or 16)) or false
    if values[index] then
        present = present + 1
    end
end
if failure then
    return {failure}
end
local finished, event = enteredAt, ''
if adopted then
    if present ~= #names or values[1] ~= ARGV[12] or values[3] ~= ARGV[12] then
        return {'INTENT_MISMATCH'}
    end
    finished = number(root, names[2], nil)
    if finished <= 0 or finished > now or number(root, names[4], nil) ~= finished
            or number(root, 'finishedAt', nil) ~= finished
            or field(root, 'resultCode', 32) ~= ARGV[56]
            or field(root, 'errorType', 4096) ~= ARGV[5]
            or field(root, 'resultSummary', string.len(ARGV[7])) ~= ARGV[7] then
        return {failure or 'STORAGE_MISMATCH'}
    end
    if tonumber(ARGV[50]) > finished and tonumber(ARGV[50]) - finished > drift then
        return {'CLOCK_MISMATCH'}
    end
    event = values[5]
elseif present ~= 0 or number(root, 'finishedAt', 0) ~= 0 then
    return {failure or 'INTENT_MISMATCH'}
elseif redis.call('PTTL', root) ~= -1 then
    return {'RETENTION_LIMIT'}
end
-- 可选完成字段仍须严格解释，非法材料不能被缺省零值掩盖后继续发布。
if failure then
    return {failure}
end
local retention = tonumber(ARGV[9])
local streamLimit = tonumber(ARGV[54])
if not retention or retention <= 0 or retention > maximum - finished
        or not streamLimit or streamLimit <= 0 or streamLimit > maximum then
    return {'LIMIT'}
end
local expiry = finished + retention
local handoffField = 'fanoutRootCancelHandoff'
local handoffDigestField = 'fanoutRootCancelHandoffDigest'
local handoffMarker = 'fanoutRootHandoffIntentDigest'
local reaping = ARGV[11] .. 'reaping'
local projectionFields = {
    {'runId', 32},
    {'jobName', 128},
    {'schedulerQualifier', 128},
    {'workerName', 128},
    {'protocolVersion', 16},
    {'definitionRevision', 16},
    {'contractRevision', 16},
    {'schemaId', 1024},
    {'wireCodec', 8},
    {'attempt', 16},
    {'attemptToken', 16},
    {'owner', 386},
    {'leaseUntil', 16},
    {'logicalFireAt', 16},
    {'state', 32},
    {'nextVisibleAt', 16},
    {'finishedAt', 16},
    {'resultCode', 32},
    {handoffMarker, 64}
}
local terminal = {
    SUCCEEDED = true,
    FAILED = true,
    DEAD = true,
    SKIPPED = true,
    CANCELLED = true
}

-- controlText 业务作用：拒绝非法Unicode控制材料，损坏schema或状态字段不能经交接进入新的可见状态或持久见证。
-- 参数说明：
-- - value：已受独立字节预算限制的控制文本，不含业务载荷。
-- 返回：仅规范UTF-8返回true，不转换或截断原文本。
local function controlText(value)
    local index = 1
    while index <= string.len(value) do
        local first = string.byte(value, index)
        local width = 1
        if first >= 194 and first <= 223 then
            width = 2
        elseif first >= 224 and first <= 239 then
            width = 3
        elseif first >= 240 and first <= 244 then
            width = 4
        elseif first >= 128 then
            return false
        end
        if index + width - 1 > string.len(value) then
            return false
        end
        for offset = 1, width - 1 do
            local current = string.byte(value, index + offset)
            if current < 128 or current > 191 then
                return false
            end
        end
        local second = width > 1 and string.byte(value, index + 1) or 0
        if first == 224 and second < 160 or first == 237 and second > 159
                or first == 240 and second < 144 or first == 244 and second > 143 then
            return false
        end
        index = index + width
    end
    return true
end

-- projection 业务作用：冻结交接所涉及的有界控制投影，避免读取载荷或用裸状态代替后置证据。
-- 参数说明：
-- - key：已经确认类型的候选Run。
-- 返回：固定字段数组，缺席保留false；字节超限由共同读取门禁记录，不隐式补字段。
local function projection(key)
    local result = {}
    for index, item in ipairs(projectionFields) do
        result[index] = field(key, item[1], item[2]) or false
        if result[index] and not controlText(result[index]) then
            failure = failure or 'STORAGE_MISMATCH'
        end
    end
    return result
end

-- clearIndexes 业务作用：确认候选没有另一份可见、等待或租约责任，队列清理不能隐藏正在执行的业务。
-- 参数说明：
-- - member：本次候选的规范Run身份。
-- - visible：仅完整开放后置允许的固定可见时刻，nil要求缺席。
-- 返回：三索引与指定后置一致时true；不执行索引写入。
local function clearIndexes(member, visible)
    if redis.call('ZSCORE', KEYS[2], member) or redis.call('ZSCORE', KEYS[9], member) then
        return false
    end
    local score = redis.call('ZSCORE', KEYS[4], member)
    return visible and tonumber(score) == visible or not visible and not score
end

-- streamEntry 业务作用：复验本次交接生成的原完成事件，缺席或字段矛盾不能被重复发布掩盖。
-- 参数说明：
-- - id：首次发布保存的事件ID。
-- - member：被删除fence收口的候选Run。
-- 返回：原事件精确存在时true，不写入Stream。
local function streamEntry(id, member)
    if type(id) ~= 'string' or string.len(id) > 41 or not string.match(id, '^[0-9]+%-[0-9]+$') then
        return false
    end
    local left, right = string.match(id, '^([0-9]+)%-([0-9]+)$')
    for _, part in ipairs({left, right}) do
        if string.len(part) > 20 or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or string.len(part) == 20 and part > '18446744073709551615' then
            return false
        end
    end
    if id == '0-0' then
        return false
    end
    local rows = redis.call('XRANGE', KEYS[6], id, id, 'COUNT', 1)
    local expected = {'runId', member, 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED',
        'fanoutRootCancelIntentDigest', ARGV[12]}
    if #rows ~= 1 or rows[1][1] ~= id or #rows[1][2] ~= #expected then
        return false
    end
    for index, value in ipairs(expected) do
        if rows[1][2][index] ~= value then
            return false
        end
    end
    return true
end

-- queuePlan 业务作用：在父根首写前解释最多100个潜在队首，坏后项不能等旧槽释放后才被发现。
-- 参数说明: 无。
-- 返回：只含缺席清坐标、终态清坐标、删除收口及第一合法开放的有序计划；矛盾或活动候选确定拒绝，不写Redis。
local function queuePlan()
    local entries, stopped = {}, false
    if concurrency == 'PARALLEL' then
        return entries
    end
    local kind = redis.call('TYPE', reaping).ok
    if kind ~= 'none' and kind ~= 'set' then
        return nil, 'STORAGE_MISMATCH'
    end
    if kind ~= 'none' and redis.call('PTTL', reaping) ~= -1 then
        return nil, 'RETENTION_LIMIT'
    end
    local candidates = redis.call('ZRANGE', KEYS[5], 0, 99, 'WITHSCORES')
    for index = 1, #candidates, 2 do
        local member, score = candidates[index], tonumber(candidates[index + 1])
        if string.len(member) ~= 32 or not string.match(member, '^[0-9a-f]+$') or member == ARGV[1] then
            return nil, 'IDENTITY_MISMATCH'
        end
        if not score or score < 0 or score > maximum or score ~= math.floor(score) then
            return nil, 'STORAGE_MISMATCH'
        end
        if not clearIndexes(member, nil) then
            return nil, 'STORAGE_MISMATCH'
        end
        local key = ARGV[11] .. 'run:' .. member
        local kind = redis.call('TYPE', key).ok
        local image, action = {}, 'MISSING'
        if kind ~= 'none' then
            if kind ~= 'hash' then
                return nil, 'STORAGE_MISMATCH'
            end
            image = projection(key)
            if failure then
                return nil, failure
            end
            if image[1] ~= member or image[2] ~= ARGV[8] or image[3] ~= original(29) then
                return nil, 'IDENTITY_MISMATCH'
            end
            local revision = number(key, 'definitionRevision', nil)
            local protocol = number(key, 'protocolVersion', nil)
            if not image[4] or not string.match(image[4], '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
                    or revision <= 0 or revision > currentRevision or protocol <= 0 or protocol > tonumber(original(30))
                    or number(key, 'contractRevision', nil) <= 0 or not image[8] or image[8] == ''
                    or (image[9] ~= 'JSON' and image[9] ~= 'PROTOBUF' and image[9] ~= 'RAW')
                    or number(key, 'logicalFireAt', nil) ~= score then
                return nil, failure or 'STORAGE_MISMATCH'
            end
            if terminal[image[15]] then
                local terminalFinished = number(key, 'finishedAt', nil)
                if not image[18] or image[18] == '' then
                    return nil, 'STORAGE_MISMATCH'
                end
                if terminalFinished <= 0 or redis.call('PTTL', key) <= 0 then
                    return nil, failure or 'RETENTION_LIMIT'
                end
                if terminalFinished > now then
                    return nil, 'CLOCK_MISMATCH'
                end
                action = 'REMOVE'
            elseif image[15] ~= 'BLOCKED' then
                -- 活动或其它非终态不能靠弹出坐标消失，其独立控制责任须先由对应状态机收敛。
                return nil, 'HANDOFF_REQUIRED'
            else
                local attempt = number(key, 'attempt', nil)
                -- 尚未领取的真实BLOCKED记录可以没有token；已有attempt不能以缺省零掩盖遗失的历史权威。
                local attemptToken = number(key, 'attemptToken', attempt == 0 and 0 or nil)
                local previousFinished = number(key, 'finishedAt', 0)
                number(key, 'nextVisibleAt', 0)
                if image[12] and image[12] ~= '' or number(key, 'leaseUntil', 0) ~= 0
                        or attempt > 2147483647 or attempt > 0 and attemptToken <= 0
                        or attempt == 0 and attemptToken ~= 0
                        or attempt == 0 and previousFinished ~= 0 or image[19] then
                    return nil, failure or 'STORAGE_MISMATCH'
                end
                -- 重试重新排队可保留上一次完成时刻，但历史token不得高于当前fence，不能借交接掩盖控制权回退。
                if attemptToken > fence then
                    return nil, 'FENCING_REGRESSION'
                end
                if previousFinished > now then
                    return nil, 'CLOCK_MISMATCH'
                end
                if redis.call('PTTL', key) ~= -1 then
                    return nil, 'RETENTION_LIMIT'
                end
                action = (jobState == 'DELETED' or revision <= deletedRevision) and 'CANCEL' or 'OPEN'
            end
        end
        if failure then
            return nil, failure
        end
        if not stopped then
            entries[#entries + 1] = {member, string.format('%.0f', score), action, image, ''}
            stopped = action == 'OPEN'
        end
    end
    return entries
end

-- verifyHandoff 业务作用：采用原交接时逐项复验完成后的控制投影、事件、保留期与持久委托，不补齐半完成副作用。
-- 参数说明：
-- - encoded：首次完整动作保存的有界见证文本。
-- - digest：见证的固定完整性摘要。
-- 返回：原处理计数、删除计数、开放身份及委托标记；证据缺损或后续状态无法完整证明时拒绝且不回滚业务。
local function verifyHandoff(encoded, digest)
    if type(encoded) ~= 'string' or type(digest) ~= 'string' or string.len(digest) ~= 40
            or redis.sha1hex(encoded) ~= digest then
        return nil
    end
    local ok, proof = pcall(cjson.decode, encoded)
    if not ok or type(proof) ~= 'table' or #proof ~= 5 or proof[1] ~= ARGV[12]
            or proof[2] ~= string.format('%.0f', finished) or proof[3] ~= string.format('%.0f', expiry)
            or type(proof[4]) ~= 'boolean' or type(proof[5]) ~= 'table'
            or #proof[5] < 1 or #proof[5] > 100 or concurrency == 'PARALLEL' then
        return nil
    end
    local deleted, opened, previousScore, previousID = 0, '', -1, ''
    for index, entry in ipairs(proof[5]) do
        if type(entry) ~= 'table' or #entry ~= 5 or type(entry[1]) ~= 'string'
                or string.len(entry[1]) ~= 32 or not string.match(entry[1], '^[0-9a-f]+$')
                or entry[1] == ARGV[1] or type(entry[2]) ~= 'string' or type(entry[4]) ~= 'table'
                or type(entry[5]) ~= 'string' or opened ~= '' then
            return nil
        end
        local score = tonumber(entry[2])
        if not score or score < 0 or score > maximum or score ~= math.floor(score)
                or entry[2] ~= string.format('%.0f', score) or score < previousScore
                or score == previousScore and entry[1] <= previousID
                or redis.call('ZSCORE', KEYS[5], entry[1]) then
            return nil
        end
        previousScore, previousID = score, entry[1]
        local key = ARGV[11] .. 'run:' .. entry[1]
        if entry[3] == 'MISSING' then
            if next(entry[4]) ~= nil or entry[5] ~= '' or redis.call('TYPE', key).ok ~= 'none' or not clearIndexes(entry[1], nil) then
                return nil
            end
        else
            if #entry[4] ~= #projectionFields or redis.call('TYPE', key).ok ~= 'hash' then
                return nil
            end
            local current = projection(key)
            for column, value in ipairs(current) do
                if (type(entry[4][column]) ~= 'string' and entry[4][column] ~= false) or value ~= entry[4][column] then
                    return nil
                end
            end
            if failure or current[1] ~= entry[1] or current[2] ~= ARGV[8] or current[3] ~= original(29) then
                return nil
            end
            if entry[3] == 'OPEN' then
                if index ~= #proof[5] or current[15] ~= 'QUEUED' or current[16] ~= proof[2]
                        or current[19] ~= ARGV[12] or entry[5] ~= '' or redis.call('PTTL', key) ~= -1
                        or not clearIndexes(entry[1], finished) then
                    return nil
                end
                opened = entry[1]
            elseif entry[3] == 'CANCEL' then
                local checkedAt = clock()
                local ttl = redis.call('PTTL', key)
                if current[15] ~= 'CANCELLED' or current[17] ~= proof[2] or current[18] ~= 'JOB_DELETED'
                        or current[19] ~= ARGV[12] or ttl <= 0 or ttl > expiry - enteredAt + 1
                        or not checkedAt or checkedAt < now or ttl < expiry - checkedAt - 1
                        or not clearIndexes(entry[1], nil) or not streamEntry(entry[5], entry[1]) then
                    return nil
                end
                deleted = deleted + 1
            elseif entry[3] ~= 'REMOVE' or not terminal[current[15]] or entry[5] ~= '' or not clearIndexes(entry[1], nil) then
                return nil
            end
        end
    end
    if proof[4] then
        if #proof[5] ~= 100 or opened ~= '' or redis.call('TYPE', reaping).ok ~= 'set'
                or redis.call('PTTL', reaping) ~= -1 or redis.call('SISMEMBER', reaping, ARGV[8]) ~= 1 then
            return nil
        end
    end
    return {tostring(#proof[5]), tostring(deleted), opened, proof[4] and '1' or '0'}
end

local storedHandoff = field(root, handoffField, 262144)
local storedDigest = field(root, handoffDigestField, 40)
if failure then
    return {failure}
end
if adopted then
    local ttl = redis.call('PTTL', root)
    -- PTTL使用服务端命令时刻，TIME仍会随脚本真实工作推进；用本次进入至当前的边界核对绝对保留期。
    if number(root, names[6], nil) ~= expiry or ttl <= 0 or expiry <= now
            or ttl > expiry - enteredAt + 1 or ttl < expiry - now - 1 then
        return {failure or 'RETENTION_LIMIT'}
    end
    local left, right = string.match(event, '^([0-9]+)%-([0-9]+)$')
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or string.len(part) > 20 or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or (string.len(part) == 20 and part > '18446744073709551615') then
            return {'STORAGE_MISMATCH'}
        end
    end
    if event == '0-0' or redis.call('TYPE', KEYS[6]).ok ~= 'stream' then
        return {'STORAGE_MISMATCH'}
    end
    local entries = redis.call('XRANGE', KEYS[6], event, event, 'COUNT', 1)
    local fields = {'runId', ARGV[1], 'state', ARGV[55], 'resultCode', ARGV[56],
        'fanoutRootCancelIntentDigest', ARGV[12]}
    if #entries ~= 1 or entries[1][1] ~= event or #entries[1][2] ~= #fields then
        return {'STORAGE_MISMATCH'}
    end
    for index, value in ipairs(fields) do
        if entries[1][2][index] ~= value then
            return {'STORAGE_MISMATCH'}
        end
    end
    local reply = {'ADOPTED', ARGV[55], string.format('%.0f', finished), '-1', string.format('%.0f', expiry), event, string.format('%.0f', now), ARGV[56]}
    if storedHandoff or storedDigest then
        local handoff = verifyHandoff(storedHandoff, storedDigest)
        if not handoff then
            return {failure or 'STORAGE_MISMATCH'}
        end
        if handoff[3] ~= '' then
            reply[4] = '0'
        end
        for _, value in ipairs(handoff) do
            reply[#reply + 1] = value
        end
    end
    return reply
end
if storedHandoff or storedDigest then
    return {'INTENT_MISMATCH'}
end
local handoff, rejected = queuePlan()
if not handoff then
    return {rejected}
end
local nowText, expiryText = string.format('%.0f', finished), string.format('%.0f', expiry)
-- JSON转义及新增时刻、摘要和事件都纳入写前字节余量，不能完成父根后才发现见证超过上限。
if #handoff > 0 and string.len(cjson.encode({ARGV[12], nowText, expiryText, false, handoff})) + #handoff * 256 > 262144 then
    return {'LIMIT'}
end
local requiredEvents = 1
for _, entry in ipairs(handoff) do
    if entry[3] == 'CANCEL' then
        requiredEvents = requiredEvents + 1
    end
end
-- 同次交接必须容纳全部原事件，不能由本次后续子事件裁掉自己的父根或先前子事件后仍宣称完整。
if streamLimit < requiredEvents then
    return {'LIMIT'}
end
-- 意图先于任何共享副作用，后部异常保留原请求责任，不能借重复命令补齐或重新计时。
redis.call('HSET', root, names[1], ARGV[12], names[2], nowText)
event = redis.call('XADD', KEYS[6], 'MAXLEN', '~', ARGV[54], '*',
    'runId', ARGV[1], 'state', ARGV[55], 'resultCode', ARGV[56], 'fanoutRootCancelIntentDigest', ARGV[12])
redis.call('ZREM', KEYS[2], ARGV[1])
-- 根终态先于串行槽释放；旧业务的真实退出仍由本地受管责任跟踪，事件本身不授予清理权。
redis.call('HSET', root, 'state', ARGV[55], 'finishedAt', nowText,
    'resultCode', ARGV[56], 'errorType', ARGV[5], 'resultSummary', ARGV[7], names[5], event, names[6], expiryText)
-- 首次使用有界相对Run保留期，使物理TTL沿服务端本次命令时刻建立；历史采用不再执行过期写入。
redis.call('PEXPIRE', root, ARGV[9])
if concurrency ~= 'PARALLEL' then
    redis.call('HDEL', KEYS[3], ARGV[8])
end
local wake, deletedCount, opened, delegated = '-1', 0, '', false
-- 所有候选已在父根首写前复验，根终态及旧槽释放后才发布子Run后置；发生运行时异常仍保留父根意图且不重放。
for _, entry in ipairs(handoff) do
    local member, action = entry[1], entry[3]
    local key = ARGV[11] .. 'run:' .. member
    redis.call('ZREM', KEYS[5], member)
    if action == 'CANCEL' then
        redis.call('HSET', key, 'state', 'CANCELLED', 'finishedAt', nowText,
            'resultCode', 'JOB_DELETED', handoffMarker, ARGV[12])
        entry[5] = redis.call('XADD', KEYS[6], 'MAXLEN', '~', ARGV[54], '*',
            'runId', member, 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED', 'fanoutRootCancelIntentDigest', ARGV[12])
        redis.call('PEXPIRE', key, ARGV[9])
        deletedCount = deletedCount + 1
    elseif action == 'OPEN' then
        redis.call('HSET', key, 'state', 'QUEUED', 'nextVisibleAt', nowText, handoffMarker, ARGV[12])
        redis.call('ZADD', KEYS[4], nowText, member)
        wake, opened = '0', member
    end
    if action ~= 'MISSING' then
        entry[4] = projection(key)
    end
end
if #handoff == 100 and opened == '' and redis.call('ZCARD', KEYS[5]) > 0 then
    -- 超过原子工作上限的职责必须先真实登记给reaper，不能只返回一个建议让宿主猜测是否仍需推进。
    redis.call('SADD', reaping, ARGV[8])
    delegated = true
end
if #handoff > 0 then
    local encoded = cjson.encode({ARGV[12], nowText, expiryText, delegated, handoff})
    if failure or string.len(encoded) > 262144 then
        return redis.error_reply('HANDOFF_EVIDENCE_LIMIT')
    end
    redis.call('HSET', root, handoffField, encoded, handoffDigestField, redis.sha1hex(encoded))
end
-- 完整动作结束标记最后发布，父根裸终态或已释放槽不能单独成为采用或桶对账证明。
redis.call('HSET', root, names[3], ARGV[12], names[4], nowText)
local reply = {'OK', ARGV[55], nowText, wake, expiryText, event, string.format('%.0f', now), ARGV[56]}
if #handoff > 0 then
    for _, value in ipairs({tostring(#handoff), tostring(deletedCount), opened, delegated and '1' or '0'}) do
        reply[#reply + 1] = value
    end
end
return reply
