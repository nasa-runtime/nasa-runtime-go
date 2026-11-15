-- 业务作用：在原调度分片读取有界到期候选及同刻命名空间状态，不推进任何调度或执行状态。
-- KEYS依次为schedule ZSET和control HASH；ARGV依次为候选上限、SCHEDULE模式、原分片前缀、原source。
-- 返回：权威毫秒、可缺失的最小score、命名空间状态与(name, score, revision)三元组；证据非法时固定拒绝，无部分候选。

-- positiveInteger 业务作用：限定调度时刻与定义修订的规范正整数表示，避免零、浮点或无界文本被当成完整候选。
-- 参数说明：
-- - text：待返回的固定字段文本，不进行有损转换。
-- 返回：共同精确域内的规范正整数为真，其余拒绝，不能据此授予触发权。
local function positiveInteger(text)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or not string.match(text, '^[0-9]+$') or string.sub(text, 1, 1) == '0' then
        return false
    end
    local value = tonumber(text)
    return value and value > 0 and value <= 9007199254740991 and value % 1 == 0
end

-- scoreText 业务作用：统一后端Lua交付的文本或原生整数score，防止数值返回在RESP序列化时截断小数。
-- 参数说明：
-- - value：ZSET读取交付的原始score，不执行任意对象转换。
-- 返回：共同精确域内的规范正整数文本；小数、越界或非法文本拒绝。
local function scoreText(value)
    if type(value) == 'number' then
        if value <= 0 or value > 9007199254740991 or value % 1 ~= 0 then
            return false
        end
        return string.format('%.0f', value)
    end
    if positiveInteger(value) then
        return value
    end
    return false
end

local limit = tonumber(ARGV[1])
if not limit or limit < 1 or limit > 4096 or limit % 1 ~= 0 or ARGV[2] ~= 'SCHEDULE' then
    return {'INVALID'}
end
local time = redis.call('TIME')
local now = time[1] * 1000 + math.floor(time[2] / 1000)
local nowText = string.format('%.0f', now)
if not positiveInteger(nowText) then
    return {'INVALID'}
end
local controlType = redis.call('TYPE', KEYS[2]).ok
if controlType ~= 'none' and controlType ~= 'hash' then
    return {'INVALID'}
end
-- 只有真正缺席的Control可以按默认开放解释，已有残缺状态不能形成允许触发的观察值。
local namespaceState = 'ENABLED'
if controlType == 'hash' then
    if redis.call('HSTRLEN', KEYS[2], 'namespaceState') > 7 then
        return {'INVALID'}
    end
    namespaceState = redis.call('HGET', KEYS[2], 'namespaceState')
    if namespaceState ~= 'ENABLED' and namespaceState ~= 'PAUSED' then
        return {'INVALID'}
    end
end
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'WITHSCORES', 'LIMIT', 0, limit)
local nextEntry = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local nextScore = ''
if nextEntry[2] then
    nextScore = scoreText(nextEntry[2])
    if not nextScore then
        return {'INVALID'}
    end
end
local result = {nowText, nextScore, namespaceState}
for index = 1, #due, 2 do
    local name = due[index]
    local score = scoreText(due[index + 1])
    if #name == 0 or #name > 128 or not string.match(name, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or not score then
        return {'INVALID'}
    end
    local key = ARGV[3] .. 'job:' .. name
    -- 候选只属于原source；先限制字段读取再比较，缺席或串源定义不能成为当前分片的完整候选。
    if redis.call('HSTRLEN', key, 'schedulerQualifier') ~= #ARGV[4]
            or redis.call('HGET', key, 'schedulerQualifier') ~= ARGV[4] then
        return {'SOURCE_MISMATCH'}
    end
    if redis.call('HSTRLEN', key, 'jobName') ~= #name or redis.call('HGET', key, 'jobName') ~= name
            or redis.call('HSTRLEN', key, 'definitionRevision') > 16 then
        return {'INVALID'}
    end
    local revision = redis.call('HGET', key, 'definitionRevision')
    if not positiveInteger(revision) then
        return {'INVALID'}
    end
    result[#result + 1] = name
    result[#result + 1] = score
    result[#result + 1] = revision
end
return result
