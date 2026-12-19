-- 业务作用：复验已扫描的原根坐标，按当前根状态安排下一看门时刻，或移除确切孤立坐标。
-- KEYS 为原根 HASH 与同桶 roots/watch。ARGV 为 fanoutId、最大扫描间隔、原分数、原扫描时刻、来源及五个受检根定位字段。
-- 返回：原看门回复的八字段及 Redis 时刻、下一分数、对账时刻和保留期限，或固定的缺席、陈旧和拒绝回复。

local maximum = 9007199254740991
local root, watch = KEYS[1], KEYS[2]
if #KEYS ~= 2 or #ARGV ~= 10 then
    return {'LIMIT'}
end

-- integer 业务作用：只采用共同精确范围内的规范非负整数，防止不同数字表示生成不同控制坐标。
-- 参数说明：
-- - text：控制字段或固定参数的原文本。
-- 返回：规范整数，缺席、超界或歧义文本返回 nil。
local function integer(text)
    if type(text) ~= 'string' or #text > 16 or text ~= '0' and not string.match(text, '^[1-9][0-9]*$') then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum then
        return nil
    end
    return value
end

local overLimit = false

-- field 业务作用：先核对字段存储长度再读取，损坏的大值不能扩大看门控制材料。
-- 参数说明：
-- - name：当前根的固定控制字段。
-- - limit：该字段允许的最大字节数。
-- 返回：有界字符串或 nil，超量时记录拒绝标志并阻止任何后续写入。
local function field(name, limit)
    if redis.call('HSTRLEN', root, name) > limit then
        overLimit = true
        return nil
    end
    return redis.call('HGET', root, name) or nil
end

local rootKind = redis.call('TYPE', root).ok
local watchKind = redis.call('TYPE', watch).ok
if rootKind ~= 'hash' and rootKind ~= 'none' or watchKind ~= 'zset' and watchKind ~= 'none' then
    return {'STORAGE_MISMATCH'}
end
local current = redis.call('ZSCORE', watch, ARGV[1])
if not current then
    return {'STALE'}
end
local score = tonumber(current)
local interval, expected, observedAt = integer(ARGV[2]), integer(ARGV[3]), integer(ARGV[4])
if not score or score < 0 or score > maximum or score % 1 ~= 0 or not interval or interval <= 0
        or not expected or not observedAt or observedAt <= 0 or expected > observedAt then
    return {'STORAGE_MISMATCH'}
end
-- 另一轮已经刷新或移动索引时保留其原分数，旧快照不能重新获得写入资格。
if score ~= expected then
    return {'STALE'}
end
local stamp = redis.call('TIME')
local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
if not seconds or not micros or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'CLOCK_MISMATCH'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now < observedAt or now > maximum then
    return {'CLOCK_MISMATCH'}
end
local nowText = string.format('%.0f', now)
if rootKind == 'none' then
    -- 缺根只移除通过分数复验的同一成员，避免旧观察删掉另一轮的待处理坐标。
    redis.call('ZREM', watch, ARGV[1])
    return {'NOT_FOUND', nowText}
end
if ARGV[6] == '' and redis.call('HSTRLEN', root, 'state') == 6 and redis.call('HGET', root, 'state') == 'ABSENT'
        and field('fanoutId', 32) == ARGV[1]
        and redis.call('HEXISTS', root, 'nativeAbsentCreationSealedAt') == 1
        and redis.call('HLEN', root) == 4 + redis.call('HEXISTS', root, 'nextWatchAt')
        and redis.call('HSTRLEN', root, 'nativeAbsentCreationIntent') == 64 and redis.call('PTTL', root) == -1 then
    -- 原生观察可能为缺席键补看门坐标；撤下该坐标，普通等待或删除入口仍可沿持久屏障接续。
    redis.call('ZREM', watch, ARGV[1])
    return {'NOT_FOUND', nowText}
end
if ARGV[6] == '' and (redis.call('HEXISTS', root, 'nativeAbsentCreationTimeoutAt') == 1
        or redis.call('HEXISTS', root, 'nativeAbsentCreationDeletedAt') == 1)
        and redis.call('HSTRLEN', root, 'fanoutId') == 32 and redis.call('HGET', root, 'fanoutId') == ARGV[1]
        and redis.call('HSTRLEN', root, 'expireAt') == 16 and redis.call('HGET', root, 'expireAt') == '9007199254740991'
        and redis.call('HEXISTS', root, 'snapshotId') == 0 and redis.call('PTTL', root) == -1 then
    -- 共用原生看门可能为缺席保护写入索引；只撤销这个旧待办，持久保护仍封闭原创建尝试。
    redis.call('ZREM', watch, ARGV[1])
    return {'NOT_FOUND', nowText}
end
if ARGV[6] == '' then
    -- 预读缺席后新出现的根需要重新验证身份，不能沿缺席观察处置。
    return {'STALE'}
end
local identity = {'fanoutId', 'schedulerQualifier', 'rootRunId', 'rootAttempt', 'rootJobName', 'rootScheduleShard'}
local arguments = {1, 5, 6, 7, 8, 9}
for i, name in ipairs(identity) do
    local expectedValue = ARGV[arguments[i]]
    if field(name, #expectedValue) ~= expectedValue then
        return {overLimit and 'LIMIT' or 'STALE'}
    end
end
-- 原生超时可能已经关闭创建入口而尚未发布全部终态。保留未决，禁止看门移动索引或开放下一动作。
if redis.call('HEXISTS', root, 'nativeCreationTimeoutPendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCreationReconcilePendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCreationCleanupPendingAt') == 1
        or redis.call('HEXISTS', root, 'nativeCancellationPendingCursor') == 1 then
    return {'UNSETTLED'}
end
local state = field('state', 16)
local reason = field('cancelReason', 4096) or ''
local errorType = field('errorType', 128) or ''
local nextField = integer(field('nextWatchAt', 16))
local expiry = integer(field('expireAt', 16) or '0')
local reconciled = integer(field('reconciledAt', 16) or '0')
local committed = integer(field('committedAt', 16) or '0')
if overLimit then
    return {'LIMIT'}
end
if reason ~= ARGV[10] then
    return {'STALE'}
end
if not nextField or nextField <= 0 or not expiry or not reconciled or reconciled > now or not committed
        or string.find(errorType, '[^A-Z0-9_]') then
    return {'STORAGE_MISMATCH'}
end
local terminal = state == 'SUCCEEDED' or state == 'PARTIAL_FAILED' or state == 'FAILED' or state == 'CANCELLED'
local active = state == 'COMMITTED' or state == 'WAITING_CHILDREN'
local cleanup = state == 'CLEANING' or state == 'CLEANED'
local coordinate = state == 'CREATING' or state == 'CANCELLING' or cleanup
local protectedCancel = state == 'CANCELLED' and reconciled == 0 and redis.call('HEXISTS', root, 'cancelIntentDigest') == 1
if not terminal and not active and not coordinate then
    return {'STORAGE_MISMATCH'}
end
if active and (committed <= 0 or committed > now or nextField < committed) then
    return {'STORAGE_MISMATCH'}
end
if (terminal or cleanup) and expiry <= 0
        or not terminal and not cleanup and (expiry ~= 0 or reconciled ~= 0) then
    return {'STORAGE_MISMATCH'}
end
if active and score ~= nextField then
    -- 原生退权可能只更新索引，当前入口仍须等待原分片退权证据配对后才能移动时刻。
    return {'UNPAIRED'}
end
if (state == 'CREATING' or state == 'CANCELLING') and score ~= nextField
        or terminal and score < nextField and score ~= expiry then
    return {'STORAGE_MISMATCH'}
end

local code, next = 'OK', score
if coordinate or protectedCancel then
    -- 建立、取消及清理流程先使用自身持久凭据收敛，看门入口不能覆盖其中的动作分数。
    code = 'ADVANCE_REQUIRED'
elseif terminal and reconciled > 0 then
    -- 对账可能晚于保留期限，沿旧截止立即交由回收流程，不为迟到回填续期。
    next = expiry
else
    if now > maximum - interval then
        return {'CLOCK_MISMATCH'}
    end
    -- 分片节点没有根定义时仍需给其它节点保留近期的终态回填机会。
    next = now + (terminal and math.min(interval, 250) or interval)
end
local nextText = string.format('%.0f', next)
if code == 'OK' and next ~= score then
    if active then
        -- 进行中的根以同槽成对坐标公开下一次检查，普通根原等待期限和分片权威保持原证据。
        redis.call('HSET', root, 'nextWatchAt', nextText)
    end
    -- 终态保留原根字段和对账证据，仅调整看门索引。
    redis.call('ZADD', watch, nextText, ARGV[1])
end
return {code, state, ARGV[6], ARGV[7], ARGV[8], ARGV[9], reason, errorType, nowText, nextText,
    string.format('%.0f', reconciled), string.format('%.0f', expiry)}
