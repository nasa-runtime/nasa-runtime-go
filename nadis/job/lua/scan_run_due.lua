-- 业务作用：只读取得原leases或waiting索引的有界到期Run及最小score，后续状态迁移仍须独立复验。
-- KEYS[1]为原分片索引；ARGV沿通用扫描合同为limit及两个空占位；返回{redisNow,nextScore,id,score,...}或固定拒绝。
local maxInteger = 9007199254740991
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'zset' then
    return {'STORAGE_MISMATCH'}
end
local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not seconds or not micros or seconds < 0 or micros < 0 or micros >= 1000000
        or seconds ~= math.floor(seconds) or micros ~= math.floor(micros)
        or seconds > math.floor(maxInteger / 1000) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maxInteger then
    return {'CLOCK_MISMATCH'}
end

-- scoreText 业务作用：兼容后端Lua数字回复，只让共同精确整数进入有界扫描证据，不舍入小数或大数。
-- 参数说明：
-- - value：ZSET返回的score。
-- 返回：最多16字节的规范非负整数文本，非法数字或形状返回nil。
local function scoreText(value)
    if type(value) == 'number' then
        if value < 0 or value > maxInteger or value ~= math.floor(value) then
            return nil
        end
        return string.format('%.0f', value)
    end
    if type(value) ~= 'string' or #value > 16
            or value ~= '0' and not string.match(value, '^[1-9][0-9]*$') then
        return nil
    end
    local number = tonumber(value)
    if not number or number > maxInteger then
        return nil
    end
    return value
end

local nextEntry = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local nextScore = ''
if #nextEntry > 0 then
    nextScore = scoreText(nextEntry[2])
    if not nextScore then
        return {'STORAGE_MISMATCH'}
    end
end
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'WITHSCORES', 'LIMIT', 0, ARGV[1])
local result = {string.format('%.0f', now), nextScore}
for index = 1, #due, 2 do
    local id, score = due[index], scoreText(due[index + 1])
    -- 非规范坐标不能进入后续动态Run读取或恢复入口，也不能静默省略形成部分正常快照。
    if #id ~= 32 or string.find(id, '[^0-9a-f]') or not score then
        return {'STORAGE_MISMATCH'}
    end
    result[#result + 1] = id
    result[#result + 1] = score
end
return result
