-- 业务作用：在原槽按时间与长度有界移除 Completion 事件，保留当前 Fanout 运行或对账仍引用的证据。
-- KEYS 为 Completion、普通 waiting 或 Fanout roots、可选 Fanout GC。ARGV 为角色、原槽前缀、保留毫秒、长度、批量及上次观察位置。
-- 返回 OK、实际移除数、续扫位置，或固定零写拒绝。写入发生后无法解释回执时由调用方保留未知责任。

local maximum = 9007199254740991

-- integer 业务作用：只接受共同精确范围内的运行合同与权威时间分量，阻止模糊边界驱动删除。
-- 参数说明：
-- - value：原返回的整数文本，部分后端的 TIME 也可返回 Lua 数字。
-- 返回：原非负整数或 nil。
local function integer(value)
    if type(value) == 'number' then
        if value >= 0 and value <= maximum and value == math.floor(value) then
            return value
        end
        return nil
    end
    if type(value) ~= 'string' or #value == 0 or #value > 16 or string.find(value, '%D') then
        return nil
    end
    local number = tonumber(value)
    if not number or number > maximum or string.format('%.0f', number) ~= value then
        return nil
    end
    return number
end

-- before 业务作用：按规范无符号十进制比较时刻文本，避免高于 Lua 精确范围的 Stream ID 静默舍入。
-- 参数说明：
-- - left：候选 ID 的毫秒部分。
-- - right：Redis retention 截止的毫秒文本。
-- 返回：候选严格早于截止时为 true。
local function before(left, right)
    return #left < #right or #left == #right and left < right
end

-- eventIdentity 业务作用：从有限事件字段确认同槽 Run 或 Fanout 身份，不依据无法解释的正文派生动态 Redis 键。
-- 参数说明：
-- - cells：原 Completion 条目的字段和值。
-- - field：该流角色用于关联控制证据的身份字段。
-- 返回：唯一、规范的 32 位小写身份。无法解释的事件保留原内容。
local function eventIdentity(cells, field)
    if #cells < 2 or #cells > 64 or #cells % 2 ~= 0 then
        return nil
    end
    local id
    for index = 1, #cells, 2 do
        if cells[index] == field then
            local value = cells[index + 1]
            if id or #value ~= 32 or not string.match(value, '^[0-9a-f]+$') then
                return nil
            end
            id = value
        end
    end
    return id
end

local fanout = ARGV[1] == 'FANOUT'
if not fanout and ARGV[1] ~= 'ORDINARY' or #KEYS ~= (fanout and 3 or 2) then
    return {'INPUT_MISMATCH'}
end
local retention, maxLength, limit = integer(ARGV[3]), integer(ARGV[4]), integer(ARGV[5])
if not retention or retention == 0 or not maxLength or maxLength == 0 or not limit or limit < 1 or limit > 4096 then
    return {'INPUT_MISMATCH'}
end
local streamType = redis.call('TYPE', KEYS[1]).ok
if streamType == 'none' then
    return {'OK', '0', ''}
end
if streamType ~= 'stream' then
    return {'STORAGE_MISMATCH'}
end
for index = 2, #KEYS do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if kind ~= 'none' and kind ~= 'zset' then
        return {'STORAGE_MISMATCH'}
    end
end

local stamp = redis.call('TIME')
local seconds, micros = integer(stamp[1]), integer(stamp[2])
if not seconds or not micros or micros > 999999 or seconds > math.floor(maximum / 1000) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum then
    return {'CLOCK_MISMATCH'}
end
local cutoff = string.format('%.0f', math.max(0, now - retention))
local overflow = math.max(0, redis.call('XLEN', KEYS[1]) - maxLength)
if cutoff == '0' and overflow == 0 then
    return {'OK', '0', ''}
end
local start = ARGV[6] == '' and '-' or '(' .. ARGV[6]
local finish = overflow > 0 and '+' or '(' .. cutoff .. '-0'
local rows = redis.call('XRANGE', KEYS[1], start, finish, 'COUNT', limit)
local removals, nextPosition = {}, ''
local identityField, keyPart = 'runId', 'run:'
if fanout then
    identityField, keyPart = 'fanoutId', 'root:'
end
for index, row in ipairs(rows) do
    local millis = string.match(row[1], '^([0-9]+)%-[0-9]+$')
    if not millis then
        return {'STORAGE_MISMATCH'}
    end
    if overflow == 0 and not before(millis, cutoff) then
        break
    end
    local id = eventIdentity(row[2], identityField)
    if id then
        local record = ARGV[2] .. keyPart .. id
        local kind = redis.call('TYPE', record).ok
        if kind ~= 'none' and kind ~= 'hash' then
            return {'STORAGE_MISMATCH'}
        end
        -- 一个结束的普通根仍可能参与桶的回填复验，直到 Run 或关联索引退出前保留事件。
        local pinned = redis.call('ZSCORE', KEYS[2], id)
        if fanout then
            pinned = pinned or kind == 'hash' or redis.call('ZSCORE', KEYS[3], id)
        elseif kind == 'hash' then
            pinned = pinned or redis.call('HSTRLEN', record, 'fanoutId') > 0
                or redis.call('HSTRLEN', record, 'fanoutOrdinaryFinishIntent') > 0
        end
        if not pinned then
            removals[#removals + 1] = row[1]
            overflow = math.max(0, overflow - 1)
        end
    end
    if index == limit then
        -- 受保护的历史也计入本轮观察量，续扫使同一条受保护记录不会阻塞后面的可清理项。
        nextPosition = row[1]
    end
end

-- 完成所有同槽证明后才移除选中的确切 ID，不能让一条长度裁剪命令越过受保护事件。
if #removals > 0 then
    local removed = redis.call('XDEL', KEYS[1], unpack(removals))
    if removed ~= #removals then
        return {'OUTCOME_UNKNOWN'}
    end
    return {'OK', tostring(removed), nextPosition}
end
return {'OK', '0', nextPosition}
