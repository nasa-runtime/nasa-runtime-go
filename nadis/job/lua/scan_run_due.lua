-- 业务作用：只读取得原leases或waiting索引的有界到期Run及最小score，后续状态迁移仍须独立复验。
-- KEYS[1]为原分片索引；ARGV沿通用扫描合同为limit及两个空占位；返回{redisNow,nextScore,id,score,...}或固定拒绝。
-- 等待监视器可同时给出待公布队列与完成流，附带有界公布凭据、完成流页尾和本页的旧超时候选。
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
if #KEYS == 3 then
    -- 普通等待与已提交的公布责任共用一次同槽观察，空分片不必为检查队列再次往返。
    local limit = tonumber(ARGV[2])
    if not limit or limit < 1 or limit > 64 or limit ~= math.floor(limit) then
        return {'STORAGE_MISMATCH'}
    end
    local members = redis.call('ZRANGE', KEYS[2], 0, limit - 1)
    for _, member in ipairs(members) do
        if #member > 512 then
            return {'STORAGE_MISMATCH'}
        end
    end
    local phase, forward, backward = string.match(ARGV[3], '^([FR])/([%d%-]*)/([%d%-]*)$')
    if not phase then
        phase, forward, backward = 'F', '', ''
    end
    local pageSize = math.min(16, limit)
    local rows
    if phase == 'F' then
        rows = redis.call('XRANGE', KEYS[3], forward == '' and '-' or '(' .. forward, '+', 'COUNT', pageSize)
    end
    if rows and #rows > 0 then
        forward = rows[#rows][1]
        phase = 'R'
    else
        -- 两次轮询分别追赶新事件和反向检查保留的前缀。即便重建后的尾部复用了旧 ID，前缀仍能被检查。
        rows = redis.call('XREVRANGE', KEYS[3], backward == '' and '+' or '(' .. backward, '-', 'COUNT', pageSize)
        if #rows == 0 and backward ~= '' then
            rows = redis.call('XREVRANGE', KEYS[3], '+', '-', 'COUNT', pageSize)
        end
        if #rows == 0 then
            return {result, members, {''}}
        end
        backward = #rows == pageSize and rows[#rows][1] or ''
        phase = 'F'
    end
    local history = {phase .. '/' .. forward .. '/' .. backward}
    for _, row in ipairs(rows) do
        local cells = row[2]
        if #cells == 8 and cells[1] == 'runId' and #cells[2] == 32 and cells[3] == 'state' and cells[4] == 'FAILED'
                and cells[5] == 'resultCode' and cells[6] == 'FAILED'
                and ((cells[7] == 'fanoutOrdinaryFinishIntent' and #cells[8] == 64)
                    or (cells[7] == 'errorType' and cells[8] == 'FANOUT_CREATE_TIMEOUT')) then
            history[#history + 1] = row[1]
            history[#history + 1] = cells[2]
            history[#history + 1] = cells[7] == 'errorType' and 'NATIVE' or cells[8]
        end
    end
    return {result, members, history}
end
return result
