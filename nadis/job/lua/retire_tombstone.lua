-- 业务作用：仅让到期且索引收敛已完成的删除任务退出枚举与调度，持续保留旧Run所依赖的删除和fencing历史。
-- KEYS依次为jobs、schedule、definition、fences、reaping；ARGV依次为任务名、来源、分片、期望修订和摘要。
-- 返回：{OK, now, removedJob, removedSchedule}、{PENDING, now, remainingMillis, reaping}或单项门禁；运行时错误可能已移除部分索引。

local maximum = 9007199254740991

-- 业务作用：拒绝非规范或超出共同精确域的持久整数，避免错误保留期或计数被静默降级。
-- 参数说明：
-- - text：持久字段或权威时刻的原始十进制文本。
-- - positive：是否要求严格正数。
-- 返回：可精确表示的整数，非法文本返回nil且不写入。
local function integer(text, positive)
    if type(text) ~= 'string' or #text == 0 or #text > 16 or string.find(text, '%D') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or string.format('%.0f', value) ~= text or positive and value <= 0 then
        return nil
    end
    return value
end

-- 类型门禁覆盖全部固定键，后续单条索引写失败仍按未知处理，不能假定Lua会回滚。
local allowed = {'set', 'zset', 'hash', 'hash', 'set'}
local types = {}
for index, kind in ipairs(allowed) do
    types[index] = redis.call('TYPE', KEYS[index]).ok
    if types[index] ~= 'none' and types[index] ~= kind then
        return {'STORAGE_MISMATCH'}
    end
end
if types[3] == 'none' then
    return {'NOT_FOUND'}
end
-- 任务身份与原分片必须同时成立，删除状态不能成为跨来源退出枚举的权限。
if redis.call('HGET', KEYS[3], 'schedulerQualifier') ~= ARGV[2]
        or redis.call('HGET', KEYS[3], 'jobName') ~= ARGV[1]
        or redis.call('HGET', KEYS[3], 'scheduleShard') ~= ARGV[3] then
    return {'IDENTITY_MISMATCH'}
end
if redis.call('HGET', KEYS[3], 'definitionRevision') ~= ARGV[4]
        or redis.call('HGET', KEYS[3], 'definitionDigest') ~= ARGV[5] then
    return {'DEFINITION_MISMATCH'}
end
if redis.call('HGET', KEYS[3], 'state') ~= 'DELETED' then
    return {'STATE_MISMATCH'}
end
local revision = integer(ARGV[4], true)
local deletedRevision = integer(redis.call('HGET', KEYS[3], 'deletedRevision'), true)
local deletedAt = integer(redis.call('HGET', KEYS[3], 'deletedAt'), true)
local untilAt = integer(redis.call('HGET', KEYS[3], 'tombstoneUntil'), true)
local fence = redis.call('HGET', KEYS[4], ARGV[1])
if not revision or deletedRevision ~= revision or not deletedAt or not untilAt or untilAt <= deletedAt
        or fence and not integer(fence, false) then
    return {'STORAGE_MISMATCH'}
end
local clock = redis.call('TIME')
-- 后端可能交付Lua number；仅规范化权威时刻的精确整数，不放宽持久字段的文本编码。
for index = 1, 2 do
    local value = clock[index]
    if type(value) == 'number' and value >= 0 and value <= maximum and value == math.floor(value) then
        clock[index] = string.format('%.0f', value)
    end
end
local seconds = integer(clock[1], false)
local micros = integer(clock[2], false)
if not seconds or not micros or micros > 999999 or seconds > math.floor(maximum / 1000) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum then
    return {'CLOCK_MISMATCH'}
end
local reaping = redis.call('SISMEMBER', KEYS[5], ARGV[1])
local remaining = math.max(0, untilAt - now)
-- 保留期及未完成索引收敛是共同门禁；等待不改写时刻，也不能将缺少枚举误判为无旧Run。
if remaining > 0 or reaping == 1 then
    return {'PENDING', string.format('%.0f', now), string.format('%.0f', remaining), tostring(reaping)}
end
-- 删除修订与fencing可能仍保护没有索引的旧消息，因此只移除枚举和调度，绝不删除定义或重置计数。
local removedJob = redis.call('SREM', KEYS[1], ARGV[1])
local removedSchedule = redis.call('ZREM', KEYS[2], ARGV[1])
return {'OK', string.format('%.0f', now), tostring(removedJob), tostring(removedSchedule)}
