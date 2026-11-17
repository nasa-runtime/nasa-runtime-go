-- 业务作用：在完整创建取消账及原逐片证据内发布完成事件与GC，最后收敛根终态；采用保留原事件与期限。
-- KEYS为原共同七键及原序全量shard；ARGV为原全量最终观察参数，追加retention、最终意图、原完整wire证据和完成流容量。
-- 仅专用采用路径允许读取已取消根，普通只读入口保持严格保护域；部分发布不补齐，不完成普通根或清除未知责任。
local maximum = 9007199254740991
local allKeys, allArgs = KEYS, ARGV
local total = tonumber(ARGV[10])
local readSize = 25 + (total or 0) * 2
if not total or total <= 0 or total > 1024 or total ~= math.floor(total)
        or #allKeys ~= 7 + total or #allArgs ~= readSize + 4 then
    return {'LIMIT'}
end

-- integer 业务作用：限制最终期限和容量的规范精确整数，不用歧义文本取得持久发布权。
-- 参数说明：
-- - text：明确业务参数或有界持久时刻。
-- 返回：规范正整数；非法或超共同精度范围返回nil，不补值。
local function integer(text)
    if type(text) ~= 'string' or not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local retention, streamLimit = integer(allArgs[readSize + 1]), integer(allArgs[readSize + 4])
local intent, wire = allArgs[readSize + 2], allArgs[readSize + 3]
if not retention or not streamLimit or type(intent) ~= 'string' or string.len(intent) ~= 64
        or not string.match(intent, '^[0-9a-f]+$') or type(wire) ~= 'string' or string.len(wire) > 33554432 then
    return {'LIMIT'}
end
local decoded, expected = pcall(cjson.decode, wire)
if not decoded or type(expected) ~= 'table' or #expected ~= 20 or expected[1] ~= 'OK'
        or expected[16] ~= 'CREATING_FINAL_CHECKED' or not integer(expected[2]) then
    return {'LIMIT'}
end
local rootType = redis.call('TYPE', allKeys[1]).ok
if rootType == 'none' then
    return {'NOT_FOUND'}
end
if rootType ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
if redis.call('HSTRLEN', allKeys[1], 'state') > 32 then
    return {'LIMIT'}
end
local state = redis.call('HGET', allKeys[1], 'state')
-- 只有保护中的首次发布或已有取消终态的严格采用属于本入口，其它状态不能借历史证据重新开放最终写入。
if state ~= 'CANCELLING' and state ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end
local adopted = state == 'CANCELLED'
-- 完成流与GC也属于本次发布的持久后置，损坏类型或寿命必须在任何最终意图首写之前拒绝。
for index = 3, 4 do
    local kind = redis.call('TYPE', allKeys[index]).ok
    if kind ~= 'none' and kind ~= (index == 3 and 'stream' or 'zset') then
        return {'STORAGE_MISMATCH'}
    end
    if kind ~= 'none' and redis.call('PTTL', allKeys[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local KEYS, ARGV = {allKeys[1], allKeys[2], allKeys[5], allKeys[6], allKeys[7]}, {}
for index = 8, #allKeys do
    KEYS[index - 2] = allKeys[index]
end
for index = 1, readSize do
    ARGV[index] = allArgs[index]
end

-- observe 业务作用：在同次最终发布内复验原创建合同、全量物理控制及全部独立取消账，避免分别观察拼接成权威。
-- 参数说明: 无。
-- 返回：完整当前最终证据或固定拒绝；专用组合只放开已取消根的只读核对，所有发布仍在完整后置门禁之后。
local function observe()
    -- CREATING_FINAL_EVIDENCE_READER
end

local observed = observe()
if observed[1] ~= 'OK' then
    local reasons = {
        NOT_CANCELLING = 'STATE_MISMATCH',
        PUBLICATION_MISMATCH = 'STORAGE_MISMATCH',
        LEDGER_MISMATCH = 'COUNT_MISMATCH',
        UNCONFIRMED = 'INCOMPLETE',
        NOT_READY = 'INCOMPLETE',
        COMMIT_PRESENT = 'INTENT_MISMATCH'
    }
    return {reasons[observed[1]] or observed[1]}
end
local now = integer(observed[2])
if not now or now < integer(expected[2]) then
    return {'CLOCK_MISMATCH'}
end

-- same 业务作用：逐项比较原完整wire控制证据，只有当前Redis时刻可以自然推进，不允许忽略范围外动作。
-- 参数说明：
-- - left：当前同次只读核对的有界数组或标量。
-- - right：原已整体解释的冻结数组或标量。
-- - depth：剩余嵌套预算，阻止任意深度材料扩张比较。
-- 返回：全部形状及标量一致为true；Redis空值与JSON null同义，其它差异拒绝。
local function same(left, right, depth)
    if left == false or left == cjson.null then
        left = nil
    end
    if right == false or right == cjson.null then
        right = nil
    end
    if type(left) ~= type(right) then
        return false
    end
    if type(left) ~= 'table' then
        return left == right
    end
    if depth <= 0 or #left ~= #right then
        return false
    end
    for index = 1, #left do
        if not same(left[index], right[index], depth - 1) then
            return false
        end
    end
    return true
end

for index = 1, 20 do
    if index ~= 2 and not same(observed[index], expected[index], 4) then
        return {'STALE'}
    end
end

-- field 业务作用：先限制最终字段大小再读取，损坏终态不能扩大采用预算或触发补写。
-- 参数说明：
-- - name：固定最终意图、时刻或事件字段。
-- - limit：当前字段独立字节上限。
-- 返回：原文本及是否超量；缺席保持nil，不补零。
local function field(name, limit)
    if redis.call('HSTRLEN', allKeys[1], name) > limit then
        return nil, true
    end
    return redis.call('HGET', allKeys[1], name) or nil, false
end

local names = {'cancelFinalizationKind', 'cancelFinalizationIntentDigest', 'cancelFinalizationStartedAt',
    'cancelFinalizationCompletedDigest', 'cancelFinalizationCompletedAt', 'cancelFinalizationEventId', 'finishedAt', 'expireAt'}
local values, present = {}, 0
for index, name in ipairs(names) do
    local value, oversized = field(name, (index == 2 or index == 4) and 64 or index == 6 and 41 or 16)
    if oversized then
        return {'LIMIT'}
    end
    values[index] = value or false
    if value then
        present = present + 1
    end
end
local finished, expire, eventId = now, nil, ''
if adopted then
    -- 裸CANCELLED不能取得采用权；完整同原意图、原时刻、原事件及GC必须同时成立，禁止从部分发布进入首写路径。
    if present ~= #names or values[1] ~= 'CREATING' or values[2] ~= intent or values[4] ~= intent then
        return {'INTENT_MISMATCH'}
    end
    finished = integer(values[3])
    if not finished or values[5] ~= values[3] or values[7] ~= values[3] or finished < integer(expected[2]) or finished > now then
        return {'CLOCK_MISMATCH'}
    end
    eventId = values[6]
else
    -- 既有部分意图、终态时刻或GC属于独立责任，不能由新请求覆盖、回滚或重新取得保留期。
    for index = 1, 6 do
        if values[index] then
            return {'STORAGE_MISMATCH'}
        end
    end
    if (values[7] and values[7] ~= '0') or (values[8] and values[8] ~= '0')
            or redis.call('ZSCORE', allKeys[4], allArgs[1]) then
        return {'STORAGE_MISMATCH'}
    end
end
if retention > maximum - finished then
    return {'LIMIT'}
end
expire = finished + retention
local physical, absent = observed[11], observed[19]
local batches, ledger = string.format('%.0f', #observed[20]), observed[17]
local eventFields = {
    'event', 'FANOUT_COMPLETED', 'fanoutId', allArgs[1], 'rootRunId', allArgs[2],
    'state', 'CANCELLED', 'cancelReason', allArgs[16], 'cancelFinalizationIntentDigest', intent,
    'cancelledCount', physical, 'creatingCancelledAbsentCount', absent,
    'creatingCancelLedgerDigest', ledger, 'creatingCancelBatchCount', batches
}
if adopted then
    if values[8] ~= string.format('%.0f', expire) or redis.call('TYPE', allKeys[3]).ok ~= 'stream'
            or tonumber(redis.call('ZSCORE', allKeys[4], allArgs[1])) ~= expire then
        return {'STORAGE_MISMATCH'}
    end
    local left, right = string.match(eventId, '^([0-9]+)%-([0-9]+)$')
    for _, part in ipairs({left or '', right or ''}) do
        if part == '' or string.len(part) > 20 or (string.len(part) > 1 and string.sub(part, 1, 1) == '0')
                or (string.len(part) == 20 and part > '18446744073709551615') then
            return {'STORAGE_MISMATCH'}
        end
    end
    if eventId == '0-0' then
        return {'STORAGE_MISMATCH'}
    end
    local entries = redis.call('XRANGE', allKeys[3], eventId, eventId, 'COUNT', 1)
    if #entries ~= 1 or entries[1][1] ~= eventId or not same(entries[1][2], eventFields, 1) then
        return {'STORAGE_MISMATCH'}
    end
    return {'ADOPTED', 'CANCELLED', string.format('%.0f', total), physical, absent, batches, ledger,
        string.format('%.0f', finished), string.format('%.0f', expire), eventId, string.format('%.0f', now)}
end
local nowText, expireText = string.format('%.0f', now), string.format('%.0f', expire)
-- 最终意图先于完成事件和GC，后续异常保留CANCELLING与未决责任，不能由自动重发补齐。
redis.call('HSET', allKeys[1], 'cancelFinalizationKind', 'CREATING', 'cancelFinalizationIntentDigest', intent, 'cancelFinalizationStartedAt', nowText)
eventId = redis.call('XADD', allKeys[3], 'MAXLEN', '~', allArgs[readSize + 4], '*', unpack(eventFields))
redis.call('ZADD', allKeys[4], expireText, allArgs[1])
-- 完成流只唤醒、GC不能提前回收；完整证据与根终态最后同次发布，普通根仍须另行完整复验。
redis.call('HSET', allKeys[1], 'state', 'CANCELLED', 'finishedAt', nowText, 'expireAt', expireText,
    'cancelFinalizationKind', 'CREATING', 'cancelFinalizationIntentDigest', intent, 'cancelFinalizationStartedAt', nowText,
    'cancelFinalizationCompletedDigest', intent, 'cancelFinalizationCompletedAt', nowText, 'cancelFinalizationEventId', eventId)
return {'OK', 'CANCELLED', string.format('%.0f', total), physical, absent, batches, ledger, nowText, expireText, eventId, nowText}
