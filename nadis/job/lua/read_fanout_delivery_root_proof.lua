-- 业务作用：在单桶根内有界读取原已发布投递证明，只交付历史合同，不打开分片接收或执行。
-- KEYS[1]为原root，ARGV为source、FID、RootRun、Snapshot、Worker、合同、schema、codec、总数及序号。
-- 返回空数组、固定拒绝或证明/摘要与六项原根元数据；不读取快照和参数正文，不创建marker或补齐发布。
if #KEYS ~= 1 or #ARGV ~= 10 then
    return {'LIMIT'}
end
local root = KEYS[1]
local kind = redis.call('TYPE', root).ok
if kind == 'none' then
    return {}
end
if kind ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
local names = {'schedulerQualifier', 'fanoutId', 'rootRunId', 'snapshotId', 'workerName',
    'contractRevision', 'schemaId', 'wireCodec', 'shardTotal'}
for i, name in ipairs(names) do
    -- 原请求限定全部可读取身份的预算，错误来源不能通过大字段扩张读取责任。
    if redis.call('HSTRLEN', root, name) > string.len(ARGV[i]) then
        return {'LIMIT'}
    end
    if redis.call('HGET', root, name) ~= ARGV[i] then
        return {'IDENTITY_MISMATCH'}
    end
end
-- 半发布不能作为完整可读取合同，也不能由读取过程补写证明、游标或消息。
if redis.call('HEXISTS', root, 'deliveryPendingIndex') ~= 0
        or redis.call('HEXISTS', root, 'deliveryPendingDigest') ~= 0 then
    return {'INCOMPLETE'}
end
if redis.call('HSTRLEN', root, 'state') > 32 or redis.call('HGET', root, 'state') ~= 'COMMITTED' then
    return {'STATE_MISMATCH'}
end
local fields = {'deliveryRootProof', 'deliveryRootProofDigest', 'rootJobName',
    'rootScheduleShard', 'rootAttempt', 'committedAt', 'commitEventId', 'deliveryCursor'}
local limits = {16384, 64, 128, 16, 16, 16, 41, 16}
for i, name in ipairs(fields) do
    if redis.call('HSTRLEN', root, name) > limits[i] then
        return {'LIMIT'}
    end
end
local values = redis.call('HMGET', root, unpack(fields))
local cursor = values[8] and tonumber(values[8])
if not cursor or not string.match(values[8], '^[0-9]+$')
        or (values[8] ~= '0' and string.sub(values[8], 1, 1) == '0')
        or cursor > tonumber(ARGV[9]) then
    return {'STORAGE_MISMATCH'}
end
local proof, digest = values[1], values[2]
if not proof and not digest and cursor == 0 then
    return {}
end
-- 只有没有扩展合同且已经发布当前序号的根才进入原生证据读取。候选本身不授予接收权。
if not proof and not digest and cursor > tonumber(ARGV[10]) and not values[7]
        and redis.call('HEXISTS', root, 'commitIntentDigest') == 0
        and redis.call('HEXISTS', root, 'shardPlanDigest') == 0 then
    return {'NATIVE_CANDIDATE'}
end
if not proof or not digest or proof == '' or digest == '' then
    return {'INCOMPLETE'}
end
-- 首批只有在游标发布后才解除pending，已有证明却无任何已发布前缀不能被解释为干净缺席。
if cursor == 0 then
    return {'INCOMPLETE'}
end
if cursor <= tonumber(ARGV[10]) then
    return {}
end
return values
