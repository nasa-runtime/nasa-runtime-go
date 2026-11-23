-- 业务作用：沿完整候选的唯一当前节点选择，复验指定目标的登记、合同与有限有效期，不发布接收或执行权。
-- KEYS为live、members、metadata、contract、executor、binding；ARGV前六项沿原快照，其后为node、executor、startup、app、原HB及合同或改派模式。
-- 依赖同脚本前置的规范registryNow、冻结TIME和currentMembers函数；只返回固定拒绝或十四项有界当前观察。
local failure

-- field 业务作用：在读取目标登记正文前固定单字段预算，损坏字段不能扩张接收门禁的内存责任。
-- 参数说明：
-- - key：已经核对类型的原HASH。
-- - name：固定字段或由原明确executor身份构造的有界字段。
-- - limit：该字段的最大字节数。
-- 返回：原文本或缺席false；超量记录LIMIT，不补字段。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, name)
end

-- integer 业务作用：仅采纳共同精确整数参与当前心跳、存活期及容量观察，不把空值或歧义值补成零。
-- 参数说明：
-- - text：有界原持久文本。
-- - allowZero：仅用于inflight等允许零的明确业务字段。
-- 返回：规范共同非负整数，要求正数时拒绝零；非法返回nil。
local function integer(text, allowZero)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (not allowZero and value == 0)
            or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

local actorType, bindingType = redis.call('TYPE', KEYS[5]).ok, redis.call('TYPE', KEYS[6]).ok
if actorType == 'none' then
    return {'NOT_ACTIVE'}
end
if actorType ~= 'hash' or (bindingType ~= 'none' and bindingType ~= 'string') then
    return {'STORAGE_MISMATCH'}
end
if bindingType == 'none' or redis.call('STRLEN', KEYS[6]) > 128
        or redis.call('GET', KEYS[6]) ~= ARGV[1] then
    return {'CONTRACT_MISMATCH'}
end
for i, name in ipairs({'nodeIdentity', 'executorId', 'startupId', 'applicationName'}) do
    local expected = ARGV[6 + i]
    if field(KEYS[5], name, string.len(expected)) ~= expected then
        return {failure or 'STALE_TARGET'}
    end
end
local state = field(KEYS[5], 'state', 14)
local ready = field(KEYS[5], 'fanoutReady', 5)
if not state or (state ~= 'ACTIVE' and state ~= 'DRAINING' and state ~= 'FANOUT_UNREADY')
        or (ready ~= 'true' and ready ~= 'false') then
    return {failure or 'STORAGE_MISMATCH'}
end
-- 原RUNNING可在DRAINING期间排干；新接收和改派要求ACTIVE且就绪，任何读取都不能重新发布ACTIVE。
local existingLease = #ARGV == 15 and ARGV[14] == 'EXISTING_LEASE' and ARGV[15] == ARGV[8]
if not (state == 'ACTIVE' and ready == 'true') and not (existingLease and state == 'DRAINING') then
    return {'NOT_ACTIVE'}
end
local expiry = integer(field(KEYS[5], 'expireAt', 16), false)
local heartbeatAt = integer(field(KEYS[5], 'heartbeatAt', 16), false)
local revisionText = field(KEYS[5], 'heartbeatRevision', 16)
local revision = integer(revisionText, false)
local capacityText = field(KEYS[5], 'capacity', 16)
local inflightText = field(KEYS[5], 'inflight', 16)
local capacity, inflight = integer(capacityText, false), integer(inflightText, true)
local aggregate = field(KEYS[5], 'capabilityDigest', 64)
local runtime = field(KEYS[5], 'runtime', 128)
if not expiry or not heartbeatAt or not revision or not capacity or not inflight
        or capacity > 2147483647 or inflight > capacity or expiry <= heartbeatAt or heartbeatAt > registryNow
        or type(aggregate) ~= 'string' or #aggregate ~= 64 or not string.match(aggregate, '^[0-9a-f]+$')
        or type(runtime) ~= 'string' or #runtime == 0 or not string.match(runtime, '^[A-Za-z0-9][A-Za-z0-9._:-]*$') then
    return {failure or 'STORAGE_MISMATCH'}
end
if expiry <= registryNow then
    return {'NOT_ACTIVE'}
end
-- 低于原分配快照的修订不能证明原目标仍具有当前资格；正常心跳前进保持允许。
if revision < tonumber(ARGV[11]) then
    return {'HEARTBEAT_REGRESSION'}
end
local selected = currentMembers()
if selected[1] ~= 'OK' then
    return selected
end
if selected[2] ~= string.format('%.0f', registryNow) then
    return {'CLOCK_MISMATCH'}
end
local member, previous
local targetLost = #ARGV == 15 and ARGV[14] == 'REASSIGN_TARGET_LOST'
local capacityRoute = #ARGV == 17 and ARGV[14] == 'REASSIGN_CAPACITY'
for i = 3, #selected, 7 do
    -- 原目标已恢复兼容时，旧容量失联裁决不能消耗失败配额或撤销其收件。
    if targetLost and selected[i] == ARGV[15] then
        return {'STALE_TARGET'}
    end
    if selected[i] == ARGV[7] then
        member = i
    end
    if capacityRoute and selected[i] == ARGV[15] then
        previous = i
    end
end
if not member then
    return {'NOT_ACTIVE'}
end
-- 仅确认旧进程存活不足以授权，同Node最高修订的唯一当前Startup必须仍是原接收者。
if selected[member + 1] ~= ARGV[8] or selected[member + 2] ~= ARGV[9]
        or selected[member + 3] ~= ARGV[10] then
    return {'STALE_TARGET'}
end
if selected[member + 6] ~= revisionText or selected[member + 4] ~= runtime then
    return {'STORAGE_MISMATCH'}
end
local reassignment = targetLost or capacityRoute or (#ARGV == 14 and ARGV[14] == 'REASSIGN_TARGET')
local memberCodecs = field(KEYS[3], ARGV[8] .. '|wireCodecs', 32)
local contractCodecs = field(KEYS[4], 'wireCodecs', 32)
local contractDigest = field(KEYS[4], 'canonicalDigest', 64)
-- 改派只绑定原根选定的编码；全量候选已验证实际编码相容，目标声明仍须与持久共享合同一致。
if field(KEYS[5], 'capability:' .. ARGV[1], 1) ~= '1' or memberCodecs ~= contractCodecs
        or (reassignment and (type(contractDigest) ~= 'string' or #contractDigest ~= 64 or string.find(contractDigest, '[^0-9a-f]')))
        or (not reassignment and (contractCodecs ~= ARGV[12] or contractDigest ~= ARGV[13])) then
    return {failure or 'CONTRACT_MISMATCH'}
end
local live = tonumber(redis.call('ZSCORE', KEYS[1], ARGV[8]))
local capability = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[8]))
if not live or not capability or live <= registryNow or capability <= registryNow then
    return {'NOT_ACTIVE'}
end
if live > maximum or capability > maximum or live % 1 ~= 0 or capability % 1 ~= 0
        or live > expiry or capability > expiry then
    return {'STORAGE_MISMATCH'}
end
local untilAt = math.min(expiry, live, capability)
if capacityRoute then
    local originalRevision = integer(ARGV[17], false)
    -- 已丢失兼容登记或已经被同节点新启动取代时，旧容量意图不能继续撤换；同一快照同时证明两端。
    if not originalRevision or not previous or selected[previous + 2] ~= ARGV[16] then
        return {'STALE_TARGET'}
    end
    if tonumber(selected[previous + 6]) < originalRevision then
        return {'HEARTBEAT_REGRESSION'}
    end
    local oldExecutor = selected[previous + 1]
    local oldLive = tonumber(redis.call('ZSCORE', KEYS[1], oldExecutor))
    local oldCapability = tonumber(redis.call('ZSCORE', KEYS[2], oldExecutor))
    local oldTTL = redis.call('PTTL', ARGV[6] .. 'executor:' .. oldExecutor)
    if not oldLive or not oldCapability or oldLive <= registryNow or oldCapability <= registryNow
            or (oldTTL ~= -1 and oldTTL <= 0) then
        return {'STALE_TARGET'}
    end
    untilAt = math.min(untilAt, oldLive, oldCapability)
    if oldTTL ~= -1 and oldTTL < untilAt - registryNow then
        untilAt = registryNow + oldTTL
    end
end
-- 观察不得承诺超过任一原依赖的真实寿命；共享登记键不由本入口续期。
for _, key in ipairs(KEYS) do
    local ttl = redis.call('PTTL', key)
    if ttl ~= -1 and ttl <= untilAt - registryNow then
        return {'RETENTION_LIMIT'}
    end
end
if failure then
    return {failure}
end
return {'OK', string.format('%.0f', registryNow), string.format('%.0f', untilAt),
    string.format('%.0f', heartbeatAt), capacityText, inflightText,
    selected[member], selected[member + 1], selected[member + 2], selected[member + 3],
    selected[member + 4], selected[member + 5], revisionText, aggregate}
