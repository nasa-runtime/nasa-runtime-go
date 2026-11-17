-- 业务作用：在原桶持久关闭新分片执行权，先发布CANCELLING，再建立取消watch，不读取分片正文或假定业务已退出。
-- KEYS为原root/watch；ARGV为原十五项不变根合同、取消原因及完整配置绑定的意图摘要。
-- 返回六项完整保护、四项根终态观察或单项拒绝；缺席不重建、部分保护不补、游标和已有原因不回退。
local maximum = 9007199254740991
if #KEYS ~= 2 or #ARGV ~= 17 then
    return {'IDENTITY_MISMATCH'}
end
local rootType = redis.call('TYPE', KEYS[1]).ok
if rootType == 'none' then
    return {'NOT_FOUND'}
end
local watchType = redis.call('TYPE', KEYS[2]).ok
-- 保护后不能因可预测的坏watch才失败，固定写入坐标须在关闭根之前核对。
if rootType ~= 'hash' or (watchType ~= 'none' and watchType ~= 'zset') then
    return {'STORAGE_MISMATCH'}
end
local failure

-- field 业务作用：限制根身份和取消证据读取，损坏大字段不能放大保护工作。
-- 参数说明：
-- - name：固定根合同或取消控制字段。
-- - limit：该字段允许读取的最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取正文或继续写入。
local function field(name, limit)
    if redis.call('HSTRLEN', KEYS[1], name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', KEYS[1], name) or nil
end

-- number 业务作用：让取消游标和保护时刻只依赖规范共同整数，缺席不能伪装成完整采用。
-- 参数说明：
-- - name：固定数字字段。
-- - absent：明确允许缺席时的默认值，nil表示必须存在。
-- 返回：规范非负整数；缺失或歧义记录STORAGE_MISMATCH，不补证据。
local function number(name, absent)
    local text = field(name, 16)
    if not text then
        if absent ~= nil then
            return absent
        end
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    local value = tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

local names = {'fanoutId', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard',
    'workerName', 'contractRevision', 'schemaId', 'wireCodec', 'shardTotal',
    'fanoutReceiptTimeoutMs', 'fanoutReceiptMaxRetries', 'failurePolicy', 'createDeadlineAt', 'schedulerQualifier'}
-- 同名键不能替代来源及根attempt因果身份，读取与保护之间的合同变化须整体拒绝。
for index, name in ipairs(names) do
    if field(name, string.len(ARGV[index])) ~= ARGV[index] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
local total = tonumber(ARGV[10])
if not total or total < 0 or total > 1024 or total ~= math.floor(total) then
    return {'LIMIT'}
end
local state = field('state', 32)
if failure then
    return {failure}
end
if state ~= 'CREATING' and state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN' and state ~= 'CANCELLING'
        and state ~= 'SUCCEEDED' and state ~= 'PARTIAL_FAILED' and state ~= 'FAILED' and state ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
if state == 'SUCCEEDED' or state == 'PARTIAL_FAILED' or state == 'FAILED' or state == 'CANCELLED' then
    return {'ALREADY_COMPLETED', state, ARGV[10], nowText}
end
-- 运行中分片的真实退出时间不能由取消请求决定，保护及watch不得靠物理TTL假定责任已经排干。
if redis.call('PTTL', KEYS[1]) ~= -1 or (watchType ~= 'none' and redis.call('PTTL', KEYS[2]) ~= -1) then
    return {'RETENTION_LIMIT'}
end
local cursor = number('cancelCursor', state ~= 'CANCELLING' and 0 or nil)
local reason = field('cancelReason', 4096)
local intent = field('cancelIntentDigest', 64)
local protected = field('cancelProtectedAt', 16)
if failure then
    return {failure}
end
if cursor > total then
    return {'STORAGE_MISMATCH'}
end
local scoreText = redis.call('ZSCORE', KEYS[2], ARGV[1])
local score = tonumber(scoreText)
if scoreText and (not score or score <= 0 or score > maximum or score ~= math.floor(score)) then
    return {'STORAGE_MISMATCH'}
end
if state == 'CANCELLING' then
    -- 保护可以跨后续合法取消批次采用，但不得重置游标、替换原因或凭状态补齐旧半写。
    if intent ~= ARGV[17] or reason ~= ARGV[16] then
        return {'INTENT_MISMATCH'}
    end
    local protectedAt = number('cancelProtectedAt', nil)
    local nextWatchAt = number('nextWatchAt', nil)
    if failure then
        return {failure}
    end
    if protectedAt <= 0 or protectedAt > now then
        return {'CLOCK_MISMATCH'}
    end
    if not score or score ~= nextWatchAt or nextWatchAt < protectedAt then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', 'CANCELLING', ARGV[10], string.format('%.0f', cursor),
        protected, nowText}
end
if cursor ~= 0 or intent or protected or (reason and reason ~= '') then
    return {'INTENT_MISMATCH'}
end
-- 先持久关闭新执行权，后部watch意外失败仍保持保护；调用方保留Unknown，不自动重发或补账。
redis.call('HSET', KEYS[1], 'state', 'CANCELLING', 'cancelReason', ARGV[16],
    'cancelCursor', '0', 'cancelIntentDigest', ARGV[17], 'cancelProtectedAt', nowText, 'nextWatchAt', nowText)
redis.call('ZADD', KEYS[2], nowText, ARGV[1])
return {'OK', 'CANCELLING', ARGV[10], '0', nowText, nowText}
