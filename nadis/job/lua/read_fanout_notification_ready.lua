-- 业务作用：只读观察原目标RECEIVED的当前可见性，为显式通知重驱提供同桶服务器时刻，不授予执行权。
-- KEYS依次为shard、ready、root；ARGV为原定位与合同，正文和完整执行证明由后续Start另行复验。
if #KEYS ~= 3 or #ARGV ~= 14 then
    return {'LIMIT'}
end
local maximum = 9007199254740991

-- integer 业务作用：仅允许共同精确域的规范整数进入等待时刻计算。
-- 参数说明：
-- - text：固定控制文本。
-- - zero：该坐标是否允许零值。
-- 返回：规范精确整数，非法材料为nil，不截断或补值。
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

-- field 业务作用：读取之前限制固定控制字段，探测不能被损坏字段引向大正文读取。
-- 参数说明：
-- - key：原HASH键。
-- - name：明确的控制字段。
-- - limit：该字段字节上限。
-- 返回：有界原文本或nil，缺席和超量均不形成调度许可。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        return nil
    end
    return redis.call('HGET', key, name)
end

-- component 业务作用：严格解释原生TIME组件，不让负值、小数或过量文本变成调度时刻。
-- 参数说明：
-- - value：服务端秒或微秒的原生文本或数值。
-- - limit：文本长度上限。
-- - padded：微秒允许服务端原生前导零。
-- 返回：非负整数或nil，不以本地时钟替代。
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

if not integer(ARGV[2], true) or not integer(ARGV[5], true) or not integer(ARGV[13], false) then
    return {'LIMIT'}
end
local shardType, rootType = redis.call('TYPE', KEYS[1]).ok, redis.call('TYPE', KEYS[3]).ok
if shardType == 'none' or rootType == 'none' then
    return {'STALE'}
end
if shardType ~= 'hash' or rootType ~= 'hash' or redis.call('TYPE', KEYS[2]).ok ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
if field(KEYS[1], 'state', 32) ~= 'RECEIVED' or field(KEYS[3], 'state', 32) ~= 'COMMITTED' then
    return {'STALE'}
end
-- 通知可能已经落后于分配或目标替换，等待信号不能把旧通知解释为当前任务。
local shardPairs = {{'fanoutId', 1}, {'seq', 2}, {'targetNodeIdentity', 3}, {'targetStartupId', 4},
    {'assignmentEpoch', 5}, {'workerName', 6}, {'contractRevision', 7}, {'schemaId', 8},
    {'wireCodec', 9}, {'schedulerQualifier', 10}, {'rootRunId', 11}, {'snapshotId', 12}, {'protocolVersion', 14}}
for _, pair in ipairs(shardPairs) do
    if field(KEYS[1], pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {'STALE'}
    end
end
local rootPairs = {{'fanoutId', 1}, {'rootRunId', 11}, {'snapshotId', 12}, {'workerName', 6},
    {'contractRevision', 7}, {'schemaId', 8}, {'wireCodec', 9}, {'schedulerQualifier', 10}}
for _, pair in ipairs(rootPairs) do
    if field(KEYS[3], pair[1], #ARGV[pair[2]]) ~= ARGV[pair[2]] then
        return {'STORAGE_MISMATCH'}
    end
end
local visible = integer(field(KEYS[1], 'startVisibleAt', 16), false)
local committed = integer(field(KEYS[3], 'committedAt', 16), false)
local wait = integer(ARGV[13], false)
local member = ARGV[1] .. ':' .. ARGV[2]
if not visible or not committed or committed > maximum - wait
        or tonumber(redis.call('ZSCORE', KEYS[2], member)) ~= visible then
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
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or now % 1 ~= 0 or now < committed then
    return {'CLOCK_MISMATCH'}
end
-- 固定根窗口先于可见性提示，等待不能把已经耗尽的根权威延长。
if now >= committed + wait or visible >= committed + wait then
    return {'STALE'}
end
-- 原生重试的通知分数可以晚于业务退避。这里只给出再次领取的提示，最终持权仍须复验同一原生提交与截止。
if ARGV[5] == '0' and redis.call('HEXISTS', KEYS[3], 'commitIntentDigest') == 0
        and redis.call('HEXISTS', KEYS[1], 'capacityDeferredAt') == 0 then
    local retryAt = integer(field(KEYS[1], 'retryNotBefore', 16), false)
    if retryAt and retryAt <= visible and field(KEYS[1], 'resultCode', 5) == 'RETRY' then
        visible = retryAt
    elseif field(KEYS[1], 'attempt', 16) == '0' and redis.call('HEXISTS', KEYS[3], 'deliveryRootProof') == 0 then
        -- 首投提示可立即唤起领取复验。此处不授予执行权，最终请求仍须确认整个原生批次以及原收件。
        visible = math.min(visible, now)
    end
end
local code = 'READY'
if visible > now then
    code = 'WAIT'
end
return {code, string.format('%.0f', now), string.format('%.0f', visible)}
