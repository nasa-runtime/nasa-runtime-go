-- 业务作用：沿原普通根等待证据持久收尾取消结果，先保留意图，再发布事件和根终态，最后释放无队首交接责任的旧串行槽。
-- KEYS为原六键及definition/fences/leases；ARGV为原十一参数、动作摘要、原等待三十七参数、桶最终确认、完成流容量、期望结果、桶当前时刻及原剩余预算。
-- 返回原四项前缀加保留期/事件/当前时刻/结果码，或确定拒绝；部分发布不补齐，持久终态不证明真实业务已经退出。
local maximum = 9007199254740991
if #KEYS ~= 9 or #ARGV ~= 58 or ARGV[4] ~= 'CANCELLED'
        or string.len(ARGV[12]) ~= 64 or not string.match(ARGV[12], '^[0-9a-f]+$') then
    return {'LIMIT'}
end

-- original 业务作用：按原等待合同读取固定控制参数，收尾不能重新选择其它token、定义或等待窗口。
-- 参数说明：
-- - index：原等待请求的明确参数位置。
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
-- 返回：规范非负整数；deletedRevision另允许-1，非法记录STORAGE_MISMATCH，不补字段。
local function number(key, name, absent)
    local text = field(key, name, 16)
    if not text and absent ~= nil then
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
if state ~= 'WAITING_CHILDREN' and state ~= ARGV[55] then
    return {failure or 'NOT_WAITING'}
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
-- 完成权已经移交，旧token历史与fence不能回退；等待态的空owner不能被另一执行器替换。
if token ~= original(21) or field(root, 'owner', 386) ~= '' then
    return {failure or 'STALE_OWNER'}
end
if fence < tonumber(original(21)) then
    return {failure or 'FENCING_REGRESSION'}
end
local deadline = tonumber(original(13))
if field(root, 'fanoutId', 32) ~= ARGV[2] or field(root, 'snapshotId', 32) ~= original(23)
        or number(root, 'shardTotal', nil) ~= tonumber(original(24))
        or field(root, 'fanoutIntentDigest', 64) ~= original(36)
        or number(root, 'createDeadlineAt', nil) ~= tonumber(original(18))
        or field(root, 'fanoutWaitingIntentDigest', 64) ~= original(12)
        or field(root, 'fanoutCommitIntentDigest', 64) ~= original(16)
        or field(root, 'fanoutCommittedAt', 16) ~= original(14)
        or field(root, 'fanoutCompletionId', 41) ~= original(15)
        or number(root, 'waitDeadlineAt', nil) ~= deadline then
    return {failure or 'INTENT_MISMATCH'}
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
    -- 有待交接队首时不能以完成旧根绕过后续发布责任；有界交接须另有完整证据。
    if not adopted and redis.call('ZCARD', KEYS[5]) ~= 0 then
        return {'HANDOFF_REQUIRED'}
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
    return {'ADOPTED', ARGV[55], string.format('%.0f', finished), '-1', string.format('%.0f', expiry), event, string.format('%.0f', now), ARGV[56]}
end
local nowText, expiryText = string.format('%.0f', finished), string.format('%.0f', expiry)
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
-- 完整动作结束标记最后发布，父根裸终态或已释放槽不能单独成为采用或桶对账证明。
redis.call('HSET', root, names[3], ARGV[12], names[4], nowText)
return {'OK', ARGV[55], nowText, '-1', expiryText, event, string.format('%.0f', now), ARGV[56]}
