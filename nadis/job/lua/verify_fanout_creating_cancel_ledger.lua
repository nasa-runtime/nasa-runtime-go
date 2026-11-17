-- 业务作用：按原共同账身份核对全部固定批次及物理归属，任一部分或孤立副作用阻止继续。
-- 由调用方提供同次全量observed、原5+N键、ledger、batchSize、rescan、total及规范整数/摘要解释器。
-- 返回OK、主账状态、独立缺席总数、逐批证明、主字段名及完整批次数，或单项拒绝；仅只读，不补账或回滚。
local maximum = 9007199254740991
local root, failure, used = allKeys[1], nil, 0
local now = integer(observed[2], true)
local batchCount = math.floor((total - 1) / batchSize) + 1
if not now then
    return {'CLOCK_MISMATCH'}
end

-- field 业务作用：限制独立批次账与逐片动作归属的读取工作，超量材料不能扩张首写前门禁。
-- 参数说明：
-- - key：原根或已确认存在的原序分片HASH。
-- - name：固定策略或有界批次编号派生的字段。
-- - limit：单字段最大字节数。
-- 返回：原文本或缺席nil；超量记录LIMIT，不读取超量内容或补写缺席字段。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 1048576 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

local masterNames = {
    'creatingCancelLedgerDigest', 'creatingCancelBatchSize',
    'creatingCancelBatchCount', 'creatingCancelledAbsentCount'
}
local master, masterPresent = {}, 0
for index, name in ipairs(masterNames) do
    master[index] = field(root, name, index == 1 and 64 or 16) or false
    if master[index] then
        masterPresent = masterPresent + 1
    end
end
if failure then
    return {failure}
end
if masterPresent ~= 0 and (masterPresent ~= #masterNames or master[1] ~= ledger
        or master[2] ~= string.format('%.0f', batchSize) or master[3] ~= string.format('%.0f', batchCount)) then
    return {'INTENT_MISMATCH'}
end
local absentTotal = masterPresent == 0 and 0 or integer(master[4], false)
if absentTotal == nil then
    return {'STORAGE_MISMATCH'}
end
local proofs, registered, ownCancelled, completedBatches = {}, 0, 0, 0
local intents = {}
for batch = 0, batchCount - 1 do
    local prefix = 'creatingCancelBatch:' .. tostring(batch)
    local names = {prefix .. ':pendingDigest', prefix .. ':startedAt', prefix .. ':completedProof', prefix .. ':completedDigest'}
    local values, present = {}, 0
    for index, name in ipairs(names) do
        values[index] = field(root, name, index == 3 and 512 or (index == 2 and 16 or 64)) or false
        if values[index] then
            present = present + 1
        end
    end
    if failure then
        return {failure}
    end
    proofs[batch + 1] = false
    if present ~= 0 then
        -- 任一批的部分意图都保留独立责任，不能以选择另一范围绕过或补齐已经发生的副作用。
        if masterPresent == 0 or present ~= #names or not digest(values[1]) or values[1] ~= values[4] then
            return {'STORAGE_MISMATCH'}
        end
        -- 动作摘要绑定固定批次编号，两个范围共享同一完成摘要不能证明各自独立完成。
        if intents[values[1]] then
            return {'STORAGE_MISMATCH'}
        end
        intents[values[1]] = true
        local decoded, proof = pcall(cjson.decode, values[3])
        if not decoded or type(proof) ~= 'table' or #proof ~= 6 or proof[1] ~= values[1] or proof[2] ~= values[2] then
            return {'STORAGE_MISMATCH'}
        end
        local applied, watch = integer(proof[2], true), integer(proof[3], true)
        local cancelled, absent, already = integer(proof[4], false), integer(proof[5], false), integer(proof[6], false)
        if not applied or not watch or not cancelled or not absent or not already or applied > now
                or applied < tonumber(observed[3]) or rescan > maximum - applied or watch ~= applied + rescan then
            return {'STORAGE_MISMATCH'}
        end
        local first, size = batch * batchSize, math.min(batchSize, total - batch * batchSize)
        local physical, missing, owned = 0, 0, 0
        for index = first + 1, first + size do
            local row = observed[12][index]
            if row[1] == 'ABSENT' then
                missing = missing + 1
            elseif row[1] == 'PRESENT' and row[9] == 'CANCELLED' then
                physical = physical + 1
                local owner = field(allKeys[index + 5], 'creatingCancelIntentDigest', 64)
                if owner == values[1] then
                    -- 本批新取消与完成证明使用同一原时刻，动作标记不能为另一段物理终态历史背书。
                    if row[19] ~= proof[2] then
                        return {'STORAGE_MISMATCH'}
                    end
                    owned = owned + 1
                elseif owner then
                    return {failure or 'STORAGE_MISMATCH'}
                end
            else
                return {'STORAGE_MISMATCH'}
            end
        end
        if missing ~= absent or physical ~= cancelled + already or owned ~= cancelled then
            return {failure or 'STORAGE_MISMATCH'}
        end
        registered, ownCancelled = registered + absent, ownCancelled + cancelled
        completedBatches = completedBatches + 1
        proofs[batch + 1] = proof
    else
        -- 分片动作标记只会在本批pending之后写入，缺少本批证据不能让另一范围忽略这段未决责任。
        local first, size = batch * batchSize, math.min(batchSize, total - batch * batchSize)
        for index = first + 1, first + size do
            if observed[12][index][1] == 'PRESENT' and field(allKeys[index + 5], 'creatingCancelIntentDigest', 64) ~= nil then
                return {failure or 'STORAGE_MISMATCH'}
            end
        end
    end
end
if failure then
    return {failure}
end
-- 主策略和首批pending同次发布，只有主字段而没有任何完整批次不是可继续的初始状态。
if masterPresent ~= 0 and completedBatches == 0 then
    return {'STORAGE_MISMATCH'}
end
if registered ~= absentTotal or registered > total - tonumber(observed[6]) or ownCancelled > tonumber(observed[11]) then
    return {'STORAGE_MISMATCH'}
end
return {'OK', masterPresent, absentTotal, proofs, masterNames, completedBatches}
