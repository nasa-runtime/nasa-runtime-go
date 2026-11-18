-- 业务作用：为物理分批清理生成有界完整控制见证，后批只能采用真实已知前批的字段长度和摘要。
-- 这里只读取规范根及固定字段，不枚举未知字段名、不读取消息正文，也不修改控制或业务状态。
local controlMaximumBytes = 33554432
local controlMaximumFields = 1280

-- controlInteger 业务作用：限定根字段长度的规范精确整数，缺席和歧义长度不能授权读取任意正文。
-- 参数说明：
-- - text：必须显式给出的规范非负整数文本。
-- 返回：不超过控制字节预算的整数或nil；失败不读取正文。
local function controlInteger(text)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > controlMaximumBytes then
        return nil
    end
    return value
end

-- controlReceipt 业务作用：绑定根的全部已知字段名、长度和内容摘要，字段顺序或局部前缀不能替代完整前批确认。
-- 参数说明：
-- - cells：由固定字段读取或本批明确更新生成的长度与内容摘要表。
-- 返回：完整控制摘要、有序字段长度向量及空错误；超限或非法表整体LIMIT，不能交付部分见证。
local function controlReceipt(cells)
    if type(cells) ~= 'table' then
        return nil, nil, 'LIMIT'
    end
    local names = {}
    for name in pairs(cells) do
        if type(name) ~= 'string' or #name == 0 or #name > 128
                or not string.match(name, '^[A-Za-z0-9_:]+$') then
            return nil, nil, 'LIMIT'
        end
        names[#names + 1] = name
        if #names > controlMaximumFields then
            return nil, nil, 'LIMIT'
        end
    end
    if #names == 0 then
        return nil, nil, 'LIMIT'
    end
    table.sort(names)
    local parts, lengths, used = {}, {}, 0
    for _, name in ipairs(names) do
        local cell = cells[name]
        if type(cell) ~= 'table' or #cell ~= 2 or type(cell[1]) ~= 'number'
                or cell[1] < 0 or cell[1] ~= math.floor(cell[1]) or cell[1] > controlMaximumBytes - used
                or type(cell[2]) ~= 'string' or #cell[2] ~= 40 or string.find(cell[2], '[^0-9a-f]') then
            return nil, nil, 'LIMIT'
        end
        used = used + cell[1]
        local length = string.format('%.0f', cell[1])
        parts[#parts + 1] = name
        parts[#parts + 1] = length
        parts[#parts + 1] = cell[2]
        lengths[#lengths + 1] = {name, length}
    end
    return redis.sha1hex(cjson.encode(parts)), lengths, nil
end

-- readRootControl 业务作用：先按固定白名单和已知长度限制读取成本，再与真实前批完整摘要比对，当前自洽字段不能承接后批删除。
-- 参数说明：
-- - root：本批计划的规范根HASH坐标。
-- - candidates：按原创建批次派生的有界字段白名单，不能来自HASH枚举。
-- - known：真实前批给出的有序字段长度向量；首批为nil。
-- - expectedDigest：真实前批完整控制摘要；首批不使用。
-- 返回：完整长度及内容摘要表或固定拒绝；未知字段、字段膨胀、缺席、寿命变化或摘要不一致均无写入。
local function readRootControl(root, candidates, known, expectedDigest)
    local kind = redis.call('TYPE', root).ok
    if kind == 'none' then
        return nil, 'NOT_FOUND'
    end
    if kind ~= 'hash' then
        return nil, 'STORAGE_MISMATCH'
    end
    if redis.call('PTTL', root) ~= -1 then
        return nil, 'RETENTION_LIMIT'
    end
    local count = redis.call('HLEN', root)
    if count < 1 or count > controlMaximumFields or type(candidates) ~= 'table'
            or #candidates == 0 or #candidates > controlMaximumFields then
        return nil, 'LIMIT'
    end
    local allowed, previous = {}, ''
    for _, name in ipairs(candidates) do
        if type(name) ~= 'string' or #name == 0 or #name > 128 or name <= previous
                or not string.match(name, '^[A-Za-z0-9_:]+$') then
            return nil, 'LIMIT'
        end
        allowed[name], previous = true, name
    end
    local bounds, names = {}, candidates
    if known ~= nil then
        if type(known) ~= 'table' or #known ~= count or type(expectedDigest) ~= 'string'
                or #expectedDigest ~= 40 or string.find(expectedDigest, '[^0-9a-f]') then
            return nil, 'INTENT_MISMATCH'
        end
        names, previous = {}, ''
        local used = 0
        for _, pair in ipairs(known) do
            if type(pair) ~= 'table' or #pair ~= 2 or type(pair[1]) ~= 'string'
                    or not allowed[pair[1]] or pair[1] <= previous then
                return nil, 'LIMIT'
            end
            local length = controlInteger(pair[2])
            if not length or length > controlMaximumBytes - used then
                return nil, 'LIMIT'
            end
            used, previous = used + length, pair[1]
            bounds[pair[1]] = length
            names[#names + 1] = pair[1]
        end
    end
    local cells, used, found = {}, 0, 0
    for _, name in ipairs(names) do
        local length = redis.call('HSTRLEN', root, name)
        local exists = length > 0 or redis.call('HEXISTS', root, name) == 1
        if known ~= nil and not exists then
            return nil, 'INTENT_MISMATCH'
        end
        if exists then
            if length > controlMaximumBytes - used or known ~= nil and length > bounds[name] then
                return nil, 'LIMIT'
            end
            used, found = used + length, found + 1
            local value = redis.call('HGET', root, name)
            cells[name] = {length, redis.sha1hex(value)}
        end
    end
    -- 已知字段数必须覆盖完整HASH；未知或超长字段名只导致拒绝，不能借枚举字段扩大当前读取成本。
    if found ~= count then
        return nil, 'INTENT_MISMATCH'
    end
    if known ~= nil then
        local digest, _, failure = controlReceipt(cells)
        if failure then
            return nil, failure
        end
        if digest ~= expectedDigest then
            return nil, 'INTENT_MISMATCH'
        end
    end
    return cells, nil
end
