-- 业务作用：同次核对完整创建取消账及全部物理终态与缺席覆盖，不将两类计数相加单独作为最终证据。
-- KEYS沿原5+N全量发布观察；ARGV沿原22+2N发布观察并追加共同账摘要、原清理批量及再扫描间隔。
-- 返回原完整发布观察、明确最终核对标记、共同账、批量、独立缺席总数及全量逐批证明；不写状态、marker、事件、TTL或GC。
local maximum = 9007199254740991
local allKeys, allArgs = KEYS, ARGV
local total = tonumber(ARGV[10])
local readSize = 22 + (total or 0) * 2
if not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or #allKeys ~= 5 + total or #allArgs ~= readSize + 3 then
    return {'LIMIT'}
end

-- integer 业务作用：解释共同账的规范精确整数，缺席或歧义不能形成最终覆盖证明。
-- 参数说明：
-- - text：固定控制字段的原文本。
-- - positive：要求严格正值时为true。
-- 返回：规范整数或nil，不补零或改写保存的时刻。
local function integer(text, positive)
    if type(text) ~= 'string' or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (positive and value == 0) then
        return nil
    end
    return value
end

-- digest 业务作用：限制原共同账与逐批摘要的规范形状，摘要必须配合完整当前事实核对。
-- 参数说明：
-- - text：明确传入或持久化的SHA256文本。
-- 返回：仅64字符小写hex为true，不单独授予最终化或清理权。
local function digest(text)
    return type(text) == 'string' and string.len(text) == 64 and string.match(text, '^[0-9a-f]+$') ~= nil
end

local ledger = allArgs[readSize + 1]
local batchSize, rescan = integer(allArgs[readSize + 2], true), integer(allArgs[readSize + 3], true)
if not digest(ledger) or not batchSize or not rescan then
    return {'LIMIT'}
end
local ARGV = {}
for index = 1, readSize do
    ARGV[index] = allArgs[index]
end

-- observe 业务作用：在同次最终观察中核对原创建意图、完整取消保护、全量发布账和执行索引，不读取业务正文。
-- 参数说明: 无。
-- 返回：完整当前发布观察或固定拒绝，不写入或推进取消。
local function observe()
    -- CREATING_PUBLICATION_READER
end

local observed = observe()
if observed[1] ~= 'OK' then
    return observed
end

-- verifyLedger 业务作用：与动作入口复用全部批次责任门禁，读取不能绕过部分意图或孤立物理副作用。
-- 参数说明: 无。
-- 返回：完整共同账及逐批证明，或固定拒绝；不补齐任何持久字段。
local function verifyLedger()
    -- CREATING_CANCEL_LEDGER_READER
end

local verified = verifyLedger()
if verified[1] ~= 'OK' then
    return verified
end
local batchCount = math.floor((total - 1) / batchSize) + 1
-- 所有固定范围都必须有完整动作证明，尚有未处理范围时计数再接近总数也不能取得最终化证据。
if verified[2] == 0 or verified[6] ~= batchCount then
    return {'NOT_READY'}
end
local absentTotal = verified[3]
if absentTotal <= 0 then
    return {'NOT_READY'}
end
local actions, lastWatch = {}, 0
for index = 1, batchCount do
    local proof = verified[4][index]
    local first = (index - 1) * batchSize
    local count = math.min(batchSize, total - first)
    if not proof then
        return {'NOT_READY'}
    end
    lastWatch = math.max(lastWatch, tonumber(proof[3]))
    actions[index] = {
        string.format('%.0f', index - 1), string.format('%.0f', first), string.format('%.0f', count),
        proof[1], proof[2], proof[3], proof[4], proof[5], proof[6]
    }
end
-- 完整逐片和逐批覆盖已经成立，再独立核对总量及最后watch，单独的声明计数不能替代上述事实。
if tonumber(observed[11]) + absentTotal ~= total or tonumber(observed[6]) ~= tonumber(observed[11])
        or tonumber(observed[5]) ~= lastWatch then
    return {'LEDGER_MISMATCH'}
end
observed[16] = 'CREATING_FINAL_CHECKED'
observed[17] = ledger
observed[18] = allArgs[readSize + 2]
observed[19] = string.format('%.0f', absentTotal)
observed[20] = actions
return observed
