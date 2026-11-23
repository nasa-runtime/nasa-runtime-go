-- 业务作用：以已退权的原分片和实际到期索引复验 watch 时刻，并同步同一根的配对字段。
-- KEYS：原根、分片、watch、receipts、ready、leases、GC。
-- ARGV：原根身份、Worker 合同、现存分配和原执行凭证、根和租约窗口，以及可选的原扫描分数。
-- 返回：同步后的 Redis 时刻，或固定零写拒绝；不修改任何索引、消息或执行权。
if #KEYS ~= 7 or (#ARGV ~= 24 and #ARGV ~= 25) then
    return {'COORDINATES'}
end
local root, shard, watch, receipts, ready, leases, gc = unpack(KEYS)
local maximum = 9007199254740991
local oversized = false

-- field 业务作用：只读取同步所需的有界控制字段，根快照和业务正文不进入 watch 裁决。
-- 参数说明：
-- - key：已核对类型的根或分片。
-- - name：固定控制字段名或原稳定分片的 fence。
-- - limit：原字段业务字节上限。
-- 返回：有界原文本或缺席；超量记录拒绝，后续不得同步。
local function field(key, name, limit)
    if redis.call('HSTRLEN', key, name) > limit then
        oversized = true
        return nil
    end
    return redis.call('HGET', key, name) or nil
end

-- integer 业务作用：只有精确十进制整数可以作为到期证据，保持根字段与 ZSET 的持久表示一致。
-- 参数说明：
-- - text：原有界文本。
-- - zero：该控制数字是否允许零。
-- 返回：合法精确值；缺席、非规范及超界文本返回 nil。
local function integer(text, zero)
    if type(text) ~= 'string' or #text == 0 or #text > 16
            or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        return nil
    end
    local value = tonumber(text)
    if not value or value > maximum or (value == 0 and not zero) or string.format('%.0f', value) ~= text then
        return nil
    end
    return value
end

for index, kind in ipairs({'hash', 'hash', 'zset', 'zset', 'zset', 'zset', 'zset'}) do
    local actual = redis.call('TYPE', KEYS[index]).ok
    if actual ~= kind and (index <= 3 or actual ~= 'none') then
        return {'COORDINATES'}
    end
end
local state = field(root, 'state', 32)
if (state ~= 'COMMITTED' and state ~= 'WAITING_CHILDREN') or field(root, 'failurePolicy', 32) ~= 'REASSIGN_ON_FAILURE'
        or field(shard, 'state', 32) ~= 'AWAITING_CAPABILITY' or field(shard, 'errorType', 19) ~= 'LEASE_EXPIRED' then
    return {'COORDINATES'}
end
-- 原租约撤权或批次发布尚未收口时保留其保护，不以接续 watch 名义覆盖待核对的迁移。
if redis.call('HEXISTS', shard, 'fanoutLeaseRecoveryIntent') == 1
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') == 1
        or redis.call('HEXISTS', root, 'deliveryPendingIndex') == 1
        or redis.call('HEXISTS', root, 'nativeDeliveryPendingCursor') == 1
        or redis.call('HEXISTS', root, 'cancelIntentDigest') == 1
        or redis.call('HEXISTS', shard, 'cancelRequestedAt') == 1 then
    return {'UNSETTLED'}
end
for _, pair in ipairs({{'fanoutId', 1}, {'rootRunId', 3}, {'workerName', 5}, {'contractRevision', 6},
        {'schemaId', 7}, {'wireCodec', 8}, {'shardTotal', 9}, {'schedulerQualifier', 10}, {'snapshotId', 24}}) do
    local expected = ARGV[pair[2]]
    if field(root, pair[1], #expected) ~= expected or field(shard, pair[1], #expected) ~= expected then
        return {'COORDINATES'}
    end
end
for _, pair in ipairs({{'seq', 2}, {'shardIndex', 2}, {'executionKey', 11}, {'assignmentEpoch', 12},
        {'assignmentCount', 13}, {'attempt', 14}, {'attemptToken', 15}, {'targetNodeIdentity', 16},
        {'targetStartupId', 17}, {'targetHeartbeatRevision', 18}, {'inboxMessageId', 19},
        {'receiptDeadlineAt', 20}, {'startVisibleAt', 21}}) do
    local expected = ARGV[pair[2]]
    if field(shard, pair[1], #expected) ~= expected then
        return {'COORDINATES'}
    end
end
local seq, total = integer(ARGV[2], true), integer(ARGV[9], false)
local cursor = integer(field(root, 'deliveryCursor', 16), false)
local committed = integer(field(root, 'committedAt', 16), false)
local storedAt = integer(field(root, 'nextWatchAt', 16), false)
-- ZSET 分数按精确整数裁决，后端的数字表示不改变根 HASH 的规范文本要求。
local indexedAt = tonumber(redis.call('ZSCORE', watch, ARGV[1]))
if ARGV[25] and indexedAt ~= integer(ARGV[25], false) then
    -- 本轮扫描后索引已经移动时，保留更新的责任，交由新的到期观察处理。
    return {'COORDINATES'}
end
local startedAt = integer(field(shard, 'startedAt', 16), false)
local receivedAt = integer(field(shard, 'receivedAt', 16), false)
local visibleAt = integer(ARGV[21], false)
local leaseMillis, waitMillis = integer(ARGV[22], false), integer(ARGV[23], false)
local receiver = ARGV[16] .. ':' .. ARGV[17]
local member = ARGV[1] .. ':' .. ARGV[2]
-- 必须证实原分配已接收、取得实际 fence 且已退权。直接通知可以先于 Ready 重驱时刻取得执行权。
if not seq or not total or total > 1024 or not cursor or cursor <= seq or cursor > total or not committed
        or not storedAt or storedAt < committed or not indexedAt or indexedAt < committed
        or indexedAt > maximum or indexedAt % 1 ~= 0
        or not startedAt or not receivedAt or receivedAt < committed or not visibleAt
        or visibleAt < receivedAt or startedAt < receivedAt or not leaseMillis or not waitMillis
        or not integer(ARGV[15], false) or field(root, 'fence:' .. ARGV[2], 16) ~= ARGV[15]
        or field(root, 'rootAttempt', 16) ~= ARGV[4] or field(shard, 'receivedByExecutorId', #receiver) ~= receiver
        or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 0) ~= ''
        or redis.call('ZSCORE', receipts, member) or redis.call('ZSCORE', ready, member)
        or redis.call('ZSCORE', leases, member) or redis.call('ZSCORE', gc, ARGV[1]) or oversized then
    return {'COORDINATES'}
end
local clock = redis.call('TIME')
local seconds, micros = tonumber(clock[1]), tonumber(clock[2])
if not seconds or seconds < 0 or seconds % 1 ~= 0 or seconds > math.floor(maximum / 1000)
        or not micros or micros < 0 or micros >= 1000000 or micros % 1 ~= 0 then
    return {'COORDINATES'}
end
local now = seconds * 1000 + math.floor(micros / 1000)
if now <= 0 or now > maximum or indexedAt > now or committed > maximum - waitMillis
        or now >= committed + waitMillis or indexedAt - startedAt < leaseMillis then
    return {'COORDINATES'}
end
local at = string.format('%.0f', indexedAt)
if indexedAt ~= storedAt then
    local remaining = committed + waitMillis - now
    for _, key in ipairs({root, shard, watch}) do
        local ttl = redis.call('PTTL', key)
        if ttl ~= -1 and ttl <= remaining then
            return {'COORDINATES'}
        end
    end
    -- 观察已在原槽验证为过期后的调度时刻，只同步根的配对事实，后续按正常 watch 入口消费。
    redis.call('HSET', root, 'nextWatchAt', at)
end
return {'OK', at}
