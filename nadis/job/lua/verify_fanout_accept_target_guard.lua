
if #KEYS ~= 6 or (#ARGV ~= 13 and #ARGV ~= 14 and #ARGV ~= 15 and #ARGV ~= 17)
        or (#ARGV == 14 and (ARGV[14] ~= 'REASSIGN_TARGET' or ARGV[12] ~= '' or ARGV[13] ~= ''))
        or (#ARGV == 15 and not ((ARGV[14] == 'EXISTING_LEASE' and ARGV[15] == ARGV[8])
            or (ARGV[14] == 'REASSIGN_TARGET_LOST' and ARGV[12] == '' and ARGV[13] == ''
                and #ARGV[15] <= 257 and ARGV[15] ~= ARGV[7]
                and string.match(ARGV[15], '^[A-Za-z0-9][A-Za-z0-9._-]*:[A-Za-z0-9][A-Za-z0-9._-]*$'))))
        or (#ARGV == 17 and (ARGV[14] ~= 'REASSIGN_CAPACITY' or ARGV[12] ~= '' or ARGV[13] ~= ''
            or #ARGV[15] > 257 or ARGV[15] == ARGV[7]
            or not string.match(ARGV[15], '^[A-Za-z0-9][A-Za-z0-9._-]*:[A-Za-z0-9][A-Za-z0-9._-]*$')
            or #ARGV[16] > 128 or not string.match(ARGV[16], '^[A-Za-z0-9][A-Za-z0-9._:%-]*$'))) then
    return {'LIMIT'}
end
local maximum = 9007199254740991
local stamp = redis.call('TIME')
if type(stamp) ~= 'table' or #stamp ~= 2 then
    return {'CLOCK_MISMATCH'}
end

-- component 业务作用：兼容Redis原生文本与数值TIME组件，同时拒绝小数、符号文本和无限工作量。
-- 参数说明：
-- - value：当前Redis实现返回的单个TIME组件。
-- - limit：文本组件允许的最大字节数。
-- - padded：微秒组件允许原生零填充，秒组件保持规范十进制。
-- 返回：非负精确整数；其它类型、非法文本或非整数返回nil，不截断或补值。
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
local seconds, micros = component(stamp[1], 13, false), component(stamp[2], 6, true)
if not seconds or not micros or micros >= 1000000 then
    return {'CLOCK_MISMATCH'}
end
local registryNow = seconds * 1000 + math.floor(micros / 1000)
if registryNow <= 0 or registryNow > maximum or registryNow % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local nativeCall = redis.call

-- registryCall 业务作用：让完整候选与明确目标共享同一份已验证时刻，其它只读命令保持原语义。
-- 参数说明：
-- - command：原只读Redis命令。
-- - ...：原命令的完整键和参数。
-- 返回：TIME返回固定原组件，其它命令交付原回复，不写入或延长权威。
local function registryCall(command, ...)
    if command == 'TIME' then
        return stamp
    end
    return nativeCall(command, ...)
end
local redis = {call = registryCall}

-- currentMembers 业务作用：按完整候选预算和原合同规则选择每个Node最高修订的唯一当前Startup。
-- 参数说明: 无。
-- 返回：原完整只读选择回复或固定拒绝，不发布成员或根。
local function currentMembers()
-- CURRENT_MEMBERS
end
