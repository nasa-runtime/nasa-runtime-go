-- 业务作用：仅续期仍存活的普通RUNNING租约，并在同一步返回取消信号；持久回执不授予本地执行窗口。
-- KEYS前三项及ARGV前四项沿共同续租合同；额外三键为running、fences、定义，后九参数为冻结身份、协议、合同与并发类别。
-- 返回：{OK, redisNow, leaseUntil, cancelRequestedAt}，或固定单项拒绝；运行时异常可能已部分续期。
local maxInteger = 9007199254740991
local failure

-- text 业务作用：只读取本次门禁所需的有界控制文本，避免任意载荷进入续租原子段。
-- 参数说明：
-- - key：已核对类型的固定同槽HASH。
-- - field：控制字段或冻结job对应的槽字段。
-- - limit：该字段的有限字节上限。
-- 返回：文本或缺席nil；超限记录LIMIT，不能继续写租约。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, field) or nil
end

-- number 业务作用：让租约及fence裁决只使用共同精确非负整数，不把缺席、空串或歧义文本当成正权威。
-- 参数说明：
-- - key：已核对类型的固定HASH。
-- - field：本次必需的整数控制字段。
-- 返回：精确非负整数；缺席或非法文本记录固定拒绝，失败时零值不得开启写入。
local function number(key, field)
    local value = text(key, field, 16)
    if failure then
        return 0
    end
    if not value then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    local parsed = tonumber(value)
    if not parsed or parsed > maxInteger or (value ~= '0' and not string.match(value, '^[1-9][0-9]*$')) then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    return parsed
end

local expectedTypes = {'hash', 'zset', 'zset', 'hash', 'hash', 'hash'}
local runType
-- 所有可能读取或发布的固定坐标先核对，不能先改HASH截止再发现租约索引不可写。
for index, expected in ipairs(expectedTypes) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if index == 1 then
        runType = actual
    end
    if actual ~= 'none' and actual ~= expected then
        return {'STORAGE_MISMATCH'}
    end
end
if runType == 'none' then
    return {'STATE_MISMATCH'}
end
local state = text(KEYS[1], 'state', 32)
if failure then
    return {failure}
end
if not state then
    return {'STORAGE_MISMATCH'}
end
-- 已离开RUNNING的记录不能再取得普通执行租约，Fanout创建intent属于另一条权威路径。
if state ~= 'RUNNING' then
    return {'STATE_MISMATCH'}
end
local runID = text(KEYS[1], 'runId', 32)
local jobName = text(KEYS[1], 'jobName', 128)
local workerName = text(KEYS[1], 'workerName', 128)
local source = text(KEYS[1], 'schedulerQualifier', 128)
local definitionSource = text(KEYS[6], 'schedulerQualifier', 128)
local owner = text(KEYS[1], 'owner', 386)
local token = text(KEYS[1], 'attemptToken', 16)
local schema = text(KEYS[1], 'schemaId', 1024)
local codec = text(KEYS[1], 'wireCodec', 8)
local revision = text(KEYS[1], 'definitionRevision', 16)
local contract = text(KEYS[1], 'contractRevision', 16)
local protocol = number(KEYS[1], 'protocolVersion')
if failure then
    return {failure}
end
if runID ~= ARGV[1] or jobName ~= ARGV[5] or workerName ~= ARGV[6]
        or source ~= ARGV[7] or definitionSource ~= ARGV[7]
        or protocol > tonumber(ARGV[8]) or revision ~= ARGV[9] or contract ~= ARGV[10]
        or schema ~= ARGV[11] or not codec or codec == ''
        or not string.find(',' .. ARGV[12] .. ',', ',' .. codec .. ',', 1, true) then
    return {'IDENTITY_MISMATCH'}
end
-- 只有原owner与token均未替换时才读取租约权威，迟到续租不能延长新attempt。
if owner ~= ARGV[2] or token ~= ARGV[3] then
    return {'STALE_OWNER'}
end
local attempt = number(KEYS[1], 'attempt')
local lease = number(KEYS[1], 'leaseUntil')
local fence = number(KEYS[5], ARGV[5])
local cancelled = text(KEYS[1], 'cancelRequestedAt', 16)
if cancelled and cancelled ~= '' then
    number(KEYS[1], 'cancelRequestedAt')
end
if failure then
    return {failure}
end
if attempt <= 0 or lease <= 0 then
    return {'STORAGE_MISMATCH'}
end
if attempt > 2147483647 then
    return {'LIMIT'}
end
-- fence回退不能用续租掩盖；更高计数可来自其它并行Run，但不能低于当前token。
if fence < tonumber(ARGV[3]) then
    return {'FENCING_REGRESSION'}
end
local occupied = text(KEYS[4], ARGV[5], 32)
if failure then
    return {failure}
end
if occupied and (string.len(occupied) ~= 32 or not string.match(occupied, '^[0-9a-f]+$')) then
    return {'IDENTITY_MISMATCH'}
end
-- 串行排他发布必须仍在，续租不能为缺槽或换主的部分写入补造排他证据。
if ARGV[13] == 'PARALLEL' then
    if occupied == ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
elseif ARGV[13] == 'SERIAL_QUEUE' or ARGV[13] == 'DISCARD_IF_RUNNING' then
    if occupied ~= ARGV[1] then
        return {'STORAGE_MISMATCH'}
    end
else
    return {'IDENTITY_MISMATCH'}
end
local score = tonumber(redis.call('ZSCORE', KEYS[2], ARGV[1]))
-- HASH与恢复索引须仍指向同一截止；缺席或旧索引表示部分发布尚未收敛，不能把再次续租当成已完成收敛。
if not score or score ~= lease then
    return {'STORAGE_MISMATCH'}
end
local stamp = redis.call('TIME')
local seconds = tonumber(stamp[1])
local micros = tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
        or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros) then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
local duration = tonumber(ARGV[4])
if now <= 0 or now > maxInteger or duration <= 0 or duration > maxInteger - now then
    return {'CLOCK_MISMATCH'}
end
-- 过期表示旧attempt已经失权，必须留给恢复状态机；同owner/token不能复活旧执行窗口。
if lease <= now then
    return {'LEASE_EXPIRED'}
end
local deadline = now + duration
if deadline < lease then
    return {'CLOCK_MISMATCH'}
end
-- 所有权威证据在写前齐备，先更新记录再发布恢复索引；Lua异常仍须保留可能已发生的HASH续期责任。
redis.call('HSET', KEYS[1], 'leaseUntil', deadline)
redis.call('ZADD', KEYS[2], deadline, ARGV[1])
return {'OK', string.format('%.0f', now), string.format('%.0f', deadline), cancelled or ''}
