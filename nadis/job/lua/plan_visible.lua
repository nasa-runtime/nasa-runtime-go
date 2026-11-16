-- 业务作用：只读冻结一个分片内有界到期可见坐标及控制字段，供调用方复验任务分片和Worker派发摘要。
-- KEYS[1] visible；ARGV[1]扫描上限；ARGV[2]原分片前缀；返回{OK,redisNow,rows}或固定单项拒绝，不改变Run或索引。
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
local coordinates = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now, 'WITHSCORES', 'LIMIT', 0, ARGV[1])
local rows = {}
local prefix = ARGV[2]
local fields = {
    {'runId', 32},
    {'jobName', 128},
    {'workerName', 128},
    {'workerKey', 64},
    {'schedulerQualifier', 128},
    {'state', 32},
    {'protocolVersion', 16},
    {'definitionRevision', 16},
    {'nextVisibleAt', 16},
    {'dispatchAttempts', 16},
    {'fanoutId', 32},
    {'snapshotId', 64},
    {'rootAttempt', 16},
    {'createDeadlineAt', 16}
}
for index = 1, #coordinates, 2 do
    local id, score = coordinates[index], coordinates[index + 1]
    -- Redis兼容后端可能把score交付为Lua数字；仅共同精确整数能规范化为控制文本，不能舍入小数或越界值。
    if type(score) == 'number' then
        if score < 0 or score > maxInteger or score ~= math.floor(score) then
            return {'STORAGE_MISMATCH'}
        end
        score = string.format('%.0f', score)
    end
    -- 只有规范Run身份可以参与动态键派生，损坏坐标不能变成另一个业务对象的读取入口。
    if #id ~= 32 or string.find(id, '[^0-9a-f]') or #score > 16 then
        return {'IDENTITY_MISMATCH'}
    end
    local key = prefix .. 'run:' .. id
    local actual = redis.call('TYPE', key).ok
    if actual ~= 'none' and actual ~= 'hash' then
        return {'STORAGE_MISMATCH'}
    end
    local row = {id, score, actual}
    if actual == 'hash' then
        for _, field in ipairs(fields) do
            if redis.call('HSTRLEN', key, field[1]) > field[2] then
                return {'LIMIT'}
            end
            row[#row + 1] = redis.call('HGET', key, field[1]) or ''
        end
    end
    rows[#rows + 1] = row
end
return {'OK', string.format('%.0f', now), rows}
