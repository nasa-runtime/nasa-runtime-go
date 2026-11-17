-- 业务作用：沿原完整准备和已确认桶提交，将普通根转入提交时刻锚定的等待，索引与证据先于WAITING_CHILDREN开放。
-- KEYS前六项保原run/waiting/running/visible/waitq/completion，随后为definition/fences/leases；ARGV保原十一参数并追加可信等待和准备门禁。
-- 返回原四项等待确认后附当前时刻，或单项拒绝；不释放串行槽、不发布普通终态、不补偿未知半写。
local maximum = 9007199254740991
if #KEYS ~= 9 or #ARGV ~= 37 or ARGV[4] ~= 'COMMITTED' or ARGV[5] ~= '' or ARGV[7] ~= ''
        or ARGV[1] ~= ARGV[19] or ARGV[2] ~= ARGV[22] or ARGV[3] ~= ARGV[26] or ARGV[8] ~= ARGV[27] then
    return {'IDENTITY_MISMATCH'}
end
local expectedTypes = {'hash', 'zset', 'hash', 'zset', 'zset', 'stream', 'hash', 'hash', 'zset'}
-- 普通根及所有共同控制坐标先核对类型，不能在清owner或改等待之后才遇到坏索引。
for index, expected in ipairs(expectedTypes) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
    if index == 1 and actual == 'none' then
        return {'STATE_MISMATCH'}
    end
end
local failure

-- field 业务作用：只读取原根控制合同和固定等待证据，损坏大字段不能扩张回填工作。
-- 参数说明：
-- - key：已检查类型的固定HASH。
-- - name：冻结合同或固定控制字段。
-- - limit：该字段允许读取的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不继续写入。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：让根回填只依赖规范共同整数，缺失或歧义值不能被当作控制权威。
-- 参数说明：
-- - key：已经检查类型的HASH。
-- - name：固定数字名。
-- - absent：明确允许缺席时的缺省值，nil表示必须存在。
-- 返回：规范非负整数，deletedRevision另允许-1；异常记录STORAGE_MISMATCH，不补数据。
local function number(key, name, absent)
    local text = field(key, name, 16)
    if not text then
        if absent ~= nil then
            return absent
        end
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    if name == 'deletedRevision' and text == '-1' then
        return -1
    end
    local value = tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local root = KEYS[1]
local state = field(root, 'state', 32)
if state ~= 'FANOUT_CREATING' and state ~= 'WAITING_CHILDREN' then
    return {failure or 'STATE_MISMATCH'}
end
local source = field(root, 'schedulerQualifier', 128)
local codec = field(root, 'wireCodec', 8)
local protocol = number(root, 'protocolVersion', nil)
local attempt = number(root, 'attempt', nil)
local rootAttempt = number(root, 'rootAttempt', nil)
local token = field(root, 'attemptToken', 16)
local owner = field(root, 'owner', 386)
local lease = number(root, 'leaseUntil', nil)
local currentRevision = number(KEYS[7], 'definitionRevision', nil)
local deletedRevision = number(KEYS[7], 'deletedRevision', -1)
local cancelled = number(root, 'cancelRequestedAt', 0)
local jobState = field(KEYS[7], 'state', 32)
local fence = number(KEYS[8], ARGV[27], nil)
if failure then
    return {failure}
end
if field(root, 'runId', 32) ~= ARGV[19] or field(root, 'jobName', 128) ~= ARGV[27]
        or field(root, 'workerName', 128) ~= ARGV[28] or source ~= ARGV[29]
        or field(KEYS[7], 'schedulerQualifier', 128) ~= ARGV[29] or field(KEYS[7], 'jobName', 128) ~= ARGV[27]
        or protocol <= 0 or protocol > tonumber(ARGV[30])
        or field(root, 'definitionRevision', 16) ~= ARGV[31] or field(root, 'contractRevision', 16) ~= ARGV[32]
        or field(root, 'schemaId', 1024) ~= ARGV[33] or not codec or codec == ''
        or not string.find(',' .. ARGV[34] .. ',', ',' .. codec .. ',', 1, true) then
    return {failure or 'IDENTITY_MISMATCH'}
end
if attempt <= 0 or attempt > 2147483647 or rootAttempt ~= attempt or attempt ~= tonumber(ARGV[26])
        or lease <= 0 or currentRevision <= 0 or currentRevision < tonumber(ARGV[31])
        or not jobState or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED'
        and jobState ~= 'CONFLICT' and jobState ~= 'DELETED') then
    return {'STORAGE_MISMATCH'}
end
-- 已等待也必须复验删除与取消，不能让表面状态的采用绕过桶仍需保护的业务事实。
if jobState == 'DELETED' or tonumber(ARGV[31]) <= deletedRevision then
    return {'JOB_DELETED'}
end
if cancelled > 0 then
    return {'CANCELLED'}
end
-- 完成权已经移交，普通根仍沿原token历史；fence回退无效，平行任务推进更高fence不重写旧根。
if fence < tonumber(ARGV[21]) then
    return {'FENCING_REGRESSION'}
end
if token ~= ARGV[21] or (state == 'FANOUT_CREATING' and owner ~= ARGV[20])
        or (state == 'WAITING_CHILDREN' and owner ~= '') then
    return {'STALE_OWNER'}
end
local occupied = field(KEYS[3], ARGV[27], 32)
if failure then
    return {failure}
end
if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {'IDENTITY_MISMATCH'}
end
-- 等待不是终态，不释放串行槽；槽已换人或普通lease重新出现时拒绝把旧提交认作当前转换权。
if ARGV[35] == 'PARALLEL' then
    if occupied == ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
elseif ARGV[35] == 'SERIAL_QUEUE' or ARGV[35] == 'DISCARD_IF_RUNNING' then
    if occupied ~= ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
else
    return {'IDENTITY_MISMATCH'}
end
if redis.call('ZSCORE', KEYS[9], ARGV[1]) then
    return {'STORAGE_MISMATCH'}
end
if field(root, 'fanoutId', 32) ~= ARGV[22] or field(root, 'snapshotId', 32) ~= ARGV[23]
        or number(root, 'shardTotal', nil) ~= tonumber(ARGV[24])
        or field(root, 'fanoutIntentDigest', 64) ~= ARGV[36]
        or number(root, 'createDeadlineAt', nil) ~= tonumber(ARGV[18]) then
    return {failure or 'INTENT_MISMATCH'}
end
local deadline, committedAt, drift = tonumber(ARGV[13]), tonumber(ARGV[14]), tonumber(ARGV[37])
local duration = tonumber(ARGV[6])
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or not deadline or deadline <= 0 or deadline > maximum
        or not committedAt or committedAt <= 0 or committedAt >= tonumber(ARGV[18])
        or not duration or duration <= 0 or not drift or drift < 0
        or committedAt > maximum - duration or deadline ~= committedAt + duration
        or deadline - now > duration + drift then
    return {'CLOCK_MISMATCH'}
end
-- 普通根只沿原提交固定截止等待，跨槽延迟不能重新计时；历史创建截止已过不抹去合法已提交事实。
if now >= deadline then
    return {'DEADLINE_EXPIRED'}
end
local ttl = redis.call('PTTL', root)
if ttl ~= -1 and ttl <= deadline - now then
    return {'RETENTION_LIMIT'}
end
local waitingTTL = redis.call('PTTL', KEYS[2])
if waitingTTL ~= -1 and waitingTTL ~= -2 and waitingTTL <= deadline - now then
    return {'RETENTION_LIMIT'}
end
local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
local waitingIntent = field(root, 'fanoutWaitingIntentDigest', 64)
local commitIntent = field(root, 'fanoutCommitIntentDigest', 64)
local commitTime = field(root, 'fanoutCommittedAt', 16)
local completion = field(root, 'fanoutCompletionId', 41)
local waitingAt = field(root, 'waitDeadlineAt', 16)
if failure then
    return {failure}
end
if state == 'WAITING_CHILDREN' then
    -- 采用只确认完整既有等待，缺索引、错截止或不同提交证据不能通过重复调用补齐。
    if waitingIntent ~= ARGV[12] or commitIntent ~= ARGV[16] or commitTime ~= ARGV[14]
            or completion ~= ARGV[15] or waitingAt ~= ARGV[13] or score ~= deadline then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', 'WAITING_CHILDREN', ARGV[13], '-1', string.format('%.0f', now)}
end
if waitingIntent or commitIntent or commitTime or completion or waitingAt
        or score ~= tonumber(ARGV[18]) then
    return {'STORAGE_MISMATCH'}
end
-- 提交关联先保存，再移动原waiting；后部异常保留FANOUT_CREATING和未完成证据，不能重放补账。
redis.call('HSET', root, 'fanoutWaitingIntentDigest', ARGV[12],
    'fanoutCommitIntentDigest', ARGV[16], 'fanoutCommittedAt', ARGV[14], 'fanoutCompletionId', ARGV[15])
redis.call('ZADD', KEYS[2], ARGV[13], ARGV[1])
-- 等待态与owner清空必须在同一条根写入最后开放，不释放running、不触碰visible/waitq或普通completion。
redis.call('HSET', root, 'state', 'WAITING_CHILDREN', 'owner', '', 'waitDeadlineAt', ARGV[13])
return {'OK', 'WAITING_CHILDREN', ARGV[13], '-1', string.format('%.0f', now)}
