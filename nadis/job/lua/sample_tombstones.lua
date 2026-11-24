-- 业务作用：在原槽有界挑选保留期已到且收敛标记已退出的墓碑，实际退役须重新核对当前删除修订。
-- KEYS 为原分片的 Jobs 与 Reaping，ARGV 为候选数及原分片键前缀。
-- 返回 OK 及有界任务名，或固定拒绝。只读，不修改索引和保留期。

for _, key in ipairs(KEYS) do
    local kind = redis.call('TYPE', key).ok
    if kind ~= 'none' and kind ~= 'set' then
        return {'STORAGE_MISMATCH'}
    end
end
local limit = tonumber(ARGV[1])
if not limit or limit < 1 or limit > 16 or limit ~= math.floor(limit) then
    return {'LIMIT'}
end
local names = redis.call('SRANDMEMBER', KEYS[1], limit)
local result = {'OK'}
if #names == 0 then
    return result
end
local maximum = 9007199254740991
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros > 999999 or micros ~= math.floor(micros)
        or seconds > math.floor(maximum / 1000) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum then
    return {'CLOCK_MISMATCH'}
end
for _, name in ipairs(names) do
    -- 原分片前缀与任务名必须先成立，才能派生同槽定义坐标。
    if #name > 128 or not string.match(name, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') then
        return {'IDENTITY_MISMATCH'}
    end
    local definition = ARGV[2] .. 'job:' .. name
    if redis.call('TYPE', definition).ok ~= 'hash' or redis.call('HSTRLEN', definition, 'state') > 32 then
        return {'STORAGE_MISMATCH'}
    end
    if redis.call('HGET', definition, 'state') == 'DELETED' and redis.call('SISMEMBER', KEYS[2], name) == 0 then
        if redis.call('HSTRLEN', definition, 'tombstoneUntil') > 16 then
            return {'STORAGE_MISMATCH'}
        end
        local stored = redis.call('HGET', definition, 'tombstoneUntil')
        local untilAt = tonumber(stored)
        if not untilAt or untilAt <= 0 or untilAt > maximum or string.format('%.0f', untilAt) ~= stored then
            return {'STORAGE_MISMATCH'}
        end
        if untilAt <= now then
            result[#result + 1] = name
        end
    end
end
return result
