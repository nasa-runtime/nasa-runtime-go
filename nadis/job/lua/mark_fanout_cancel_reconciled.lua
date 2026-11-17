-- 业务作用：沿全量物理终态、完整取消动作及真实普通完成证明标记对账，完整结束标记最后发布。
-- KEYS为原最终7+N键；ARGV为原最终25参数及十四项共同对账材料，读取和发布共享原总预算。
-- PEEK严格复验原最终历史或完整后续标记，APPLY首写前再次全部核对；部分状态不补齐，不重设原保留期。
local maximum = 9007199254740991
local originalKeys, originalArgs = KEYS, ARGV

-- integer 业务作用：限定原最终历史与证明预算的共同精确整数，歧义时刻不能改变对账边界。
-- 参数说明：
-- - text：原参数或有界持久字段。
-- - positive：为true时只接受正值。
-- 返回：规范共同整数或nil；非法不发布任何标记。
local function integer(text, positive)
    if type(text) ~= 'string' or #text > 16 or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (positive and value == 0) then
        return nil
    end
    return value
end

local total = integer(originalArgs[13], false)
local size = 25
if not total or total > 1024 or #originalKeys ~= 7 + total or #originalArgs ~= size + 14 then
    return {'LIMIT'}
end
local mode, intent, rootIntent = originalArgs[size + 1], originalArgs[size + 2], originalArgs[size + 3]
local knownRoot, rootExpiry = integer(originalArgs[size + 4], true), integer(originalArgs[size + 5], true)
local processed = integer(originalArgs[size + 6], false)
local proofNow, proofHandoff = originalArgs[size + 7], originalArgs[size + 8]
local window, drift = integer(originalArgs[size + 9], true), integer(originalArgs[size + 10], false)
local finished, expiry, finalNow = integer(originalArgs[size + 11], true), integer(originalArgs[size + 12], true), integer(originalArgs[size + 14], true)
local eventId, finalIntent = originalArgs[size + 13], originalArgs[24]
local retention = integer(originalArgs[3], true)
if (mode ~= 'PEEK' and mode ~= 'APPLY') or not knownRoot or not rootExpiry or rootExpiry <= knownRoot
        or not processed or processed > 100 or not window or window > 30000 or not drift or drift > maximum - window
        or not finished or not expiry or not finalNow or finalNow < finished or not retention
        or retention > maximum - finished or expiry ~= finished + retention then
    return {'LIMIT'}
end
for _, text in ipairs({intent, rootIntent, finalIntent}) do
    if type(text) ~= 'string' or #text ~= 64 or string.find(text, '[^0-9a-f]') then
        return {'LIMIT'}
    end
end
local kind = redis.call('TYPE', originalKeys[1]).ok
-- 桶根缺席不能代表普通根或分片已经完成，也不能由当前请求重新建立一份可回收的终态。
if kind == 'none' then
    return {'NOT_FOUND'}
end
if kind ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
-- 全物理最终发布没有其它最终种类字段，不能借另一独立来源的标记混合取得对账权。
if redis.call('HEXISTS', originalKeys[1], 'cancelFinalizationKind') == 1 then
    return {'INTENT_MISMATCH'}
end
local names = {'reconciliationIntentDigest', 'reconciliationStartedAt', 'reconciliationRootObservedAt',
    'reconciliationRootHandoffDigest', 'reconciliationProofWindowMillis', 'reconciledAt',
    'reconciliationCompletedDigest', 'reconciliationCompletedAt'}
local values, present = {}, 0
for index, name in ipairs(names) do
    local limit = index == 1 and 64 or ((index == 4 or index == 7) and 40 or 16)
    if redis.call('HSTRLEN', originalKeys[1], name) > limit then
        return {'LIMIT'}
    end
    local value = redis.call('HGET', originalKeys[1], name) or nil
    -- 未对账的显式零沿原取消最终观察语义保留，零值不构成任何开始、完成或采用证据。
    if index == 6 and value == '0' then
        value = nil
    end
    values[index] = value
    if value ~= nil then
        present = present + 1
    end
end
local reconciliationCompleted = present == #names
if present > 0 and (not reconciliationCompleted or values[1] ~= intent) then
    return {'INTENT_MISMATCH'}
end
-- 原nextWatchAt保存原取消动作的历史下界；只有完整后续阶段才允许实际watch等于原expireAt。
local reconciliationWatchAt = reconciliationCompleted and expiry or nil
local reconciliationAt = reconciliationCompleted and tonumber(values[6]) or 0
local KEYS, ARGV = originalKeys, {}
for index = 1, size do
    ARGV[index] = originalArgs[index]
end

-- observe 业务作用：同次只读复验原全部逐片终态、分类计数与完整取消动作、原最终事件与GC，不进入旧最终化的首写路径。
-- 参数说明: 无。
-- 返回：完整原最终采用或固定拒绝；仅明确策略允许完整对账后的watch和reconciled字段。
local function observe()
    -- PHYSICAL_RECONCILIATION_FINAL_READER
end

local observed = observe()
if observed[1] ~= 'ADOPTED' then
    return observed
end
local now = integer(observed[8], true)
if not now or now < finalNow then
    return {'CLOCK_MISMATCH'}
end
-- 原最终确认的事件和时刻也属于私有责任链，另一份自洽的终态历史不能替代已取得的确认。
if observed[5] ~= originalArgs[size + 11] or observed[6] ~= originalArgs[size + 12] or observed[7] ~= eventId then
    return {'INTENT_MISMATCH'}
end
if redis.call('HSTRLEN', originalKeys[1], 'protocolVersion') > 16 then
    return {'LIMIT'}
end
-- 原Begin未给根写入protocolVersion，实际物理片的协议仍由全量观察核对；根若额外保存该字段则必须一致。
local rootProtocol = redis.call('HGET', originalKeys[1], 'protocolVersion')
if rootProtocol and rootProtocol ~= originalArgs[21] then
    return {'PROTOCOL_MISMATCH'}
end

-- evidenceDigest 业务作用：绑定原对账与普通动作、原最终历史和首次证明，完整采用不能重选一段历史。
-- 参数说明：
-- - at：首次桶标记时刻。
-- - rootAt：同次实际普通根观察时刻。
-- - handoff：该次完整交接见证摘要，无交接时为空。
-- - budget：首次调用实际剩余窗口。
-- 返回：固定十项字符串材料的SHA1，不读取时钟或取得新窗口。
local function evidenceDigest(at, rootAt, handoff, budget)
    return redis.sha1hex(cjson.encode({intent, rootIntent, finalIntent,
        originalArgs[size + 11], originalArgs[size + 12], eventId, at, rootAt, handoff, budget}))
end

-- validProof 业务作用：限定首次普通根证明的原有效期和跨槽时钟容差，历史采用不重新计时。
-- 参数说明：
-- - at：桶首次标记时刻。
-- - rootAt：原普通根实际观察时刻。
-- - handoff：原观察对应的交接摘要。
-- - budget：首次实际剩余窗口。
-- 返回：完整原时序及摘要形状成立时true；否则拒绝，不以普通根缺席生成证明。
local function validProof(at, rootAt, handoff, budget)
    return at ~= nil and rootAt ~= nil and rootAt >= knownRoot and rootAt < rootExpiry
        and budget ~= nil and budget <= 30000 and type(handoff) == 'string'
        and ((processed == 0 and handoff == '') or (processed > 0 and #handoff == 40 and not string.find(handoff, '[^0-9a-f]')))
        and (rootAt <= at or rootAt - at <= drift)
        and (at <= rootAt or at - rootAt <= drift + budget)
end

if reconciliationCompleted then
    -- 全部原逐片与动作事实已由同次观察核对，完整首次时序及结束摘要仍必须逐项成立，禁止补写损坏标记。
    local at, rootAt, budget = integer(values[2], true), integer(values[3], true), integer(values[5], true)
    if not at or at < finalNow or at > now or values[6] ~= values[2] or values[8] ~= values[2]
            or not validProof(at, rootAt, values[4], budget) then
        return {'CLOCK_MISMATCH'}
    end
    if values[7] ~= evidenceDigest(values[2], values[3], values[4], values[5]) then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', values[2], values[3], values[4], values[5], originalArgs[size + 12], observed[8], values[7]}
end
if mode == 'PEEK' then
    return {'NEED_ROOT_PROOF'}
end
if not validProof(now, integer(proofNow, true), proofHandoff, window) then
    return {'CLOCK_MISMATCH'}
end
-- 普通根当前证明与全部原桶事实先成立，意图先于reconciled及watch，途中异常保留未完成责任。
local nowText = observed[8]
redis.call('HSET', originalKeys[1], names[1], intent, names[2], nowText, names[3], proofNow, names[4], proofHandoff, names[5], originalArgs[size + 9])
redis.call('HSET', originalKeys[1], 'reconciledAt', nowText)
redis.call('ZADD', originalKeys[2], originalArgs[size + 12], originalArgs[1])
-- 完整结束摘要最后发布，单独reconciledAt或watch变化不能为GC授予清理权。
local digest = evidenceDigest(nowText, proofNow, proofHandoff, originalArgs[size + 9])
redis.call('HSET', originalKeys[1], names[7], digest, names[8], nowText)
return {'OK', nowText, proofNow, proofHandoff, originalArgs[size + 9], originalArgs[size + 12], nowText, digest}
