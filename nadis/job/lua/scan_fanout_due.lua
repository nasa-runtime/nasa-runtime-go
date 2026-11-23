-- 业务作用：用同一次服务端时刻只读取得原桶根数量，并独立选择根看门狗或四类期限候选。
-- KEYS[1]：原桶 roots/watch。完整期限扫描额外传入 KEYS[2..5]：receipts、ready、leases、gc。
-- ARGV[1]：每个期限索引的候选上限。
-- 返回：共同时间、根数量及所选组的 nextScore、count、member 和 score；不删除、迁移或发布状态。

local maxInteger = 9007199254740991
for index = 1, #KEYS do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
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

-- scoreText 业务作用：兼容后端Lua整数表示，只将共同安全范围的真实整数交付恢复候选。
-- 参数说明：
-- - value：原期限索引的score，不允许舍入小数或越界值。
-- 返回：规范非负整数文本，无法作为精确期限时为nil。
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

local limit = tonumber(ARGV[1])
local result = {string.format('%.0f', now), string.format('%.0f', redis.call('ZCARD', KEYS[1]))}
local firstKey = #KEYS == 1 and 1 or 2
for keyIndex = firstKey, #KEYS do
    local key = KEYS[keyIndex]
    local due = redis.call('ZRANGEBYSCORE', key, '-inf', now, 'WITHSCORES', 'LIMIT', 0, limit)
    local nextEntry = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local nextScore = ''
    if #nextEntry > 0 then
        nextScore = scoreText(nextEntry[2])
        if not nextScore then
            return {'STORAGE_MISMATCH'}
        end
    end
    result[#result + 1] = nextScore
    result[#result + 1] = string.format('%.0f', #due / 2)
    for index = 1, #due, 2 do
        local score = scoreText(due[index + 1])
        if not score then
            return {'STORAGE_MISMATCH'}
        end
        result[#result + 1] = due[index]
        result[#result + 1] = score
    end
end
return result
