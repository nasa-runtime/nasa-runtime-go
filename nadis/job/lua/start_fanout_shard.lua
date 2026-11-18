-- 业务作用：保留原领取九键二十三参数，在同次完整当前证据中递增领取分片或确认原owner尚存租约。
-- KEYS追加origin receiptChannel、notify、watch；ARGV追加32MiB内完整材料和原PUBLISH/SPUBLISH期望。
-- 返回STARTED/ADOPTED及attempt、token、redisNow、原leaseUntil和startedAt；不删除共享消息或调用Handler。
if #KEYS ~= 12 or #ARGV ~= 25 or #ARGV[24] > 33554432 then
    return {'LIMIT'}
end
if KEYS[4] ~= KEYS[6] or KEYS[4] ~= KEYS[9] or ARGV[6] ~= 'PARALLEL' or ARGV[7] ~= '0'
        or ARGV[9] ~= 'redis-job-fanout' or ARGV[11] ~= 'FANOUT' or ARGV[17] ~= '' or ARGV[18] ~= '' then
    return {'CONTRACT_MISMATCH'}
end
local sourceKeys, sourceArgs = KEYS, ARGV
local packet = cjson.decode(ARGV[24])
if packet.Starting ~= true or packet.StartLease ~= ARGV[5]
        or packet.Root.fanoutId ~= ARGV[14] or packet.ShardRunID ~= ARGV[2]
        or packet.Shard.executionKey ~= ARGV[16] then
    return {'IDENTITY_MISMATCH'}
end

-- currentClaim 业务作用：复用同一完整当前根、目标、原消息与参数门禁，领取和接收不分叉证据解释。
-- 参数说明: 无。
-- 返回：完整递增领取/原租约采用或封闭拒绝；首写之后的异常交给调用方保留未知责任。
local function currentClaim()
    local KEYS = {
        sourceKeys[4],
        sourceKeys[1],
        sourceKeys[5],
        sourceKeys[3],
        sourceKeys[10],
        sourceKeys[7],
        sourceKeys[11],
        sourceKeys[12],
        sourceKeys[8],
        sourceKeys[2]
    }
    local ARGV = {
        sourceArgs[14],
        sourceArgs[15],
        sourceArgs[12],
        sourceArgs[3],
        sourceArgs[13],
        sourceArgs[8],
        sourceArgs[25],
        sourceArgs[19],
        sourceArgs[20],
        sourceArgs[21],
        sourceArgs[22],
        sourceArgs[23],
        sourceArgs[24]
    }
