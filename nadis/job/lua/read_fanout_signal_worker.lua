-- 业务作用：只用小控制字段寻找通知的本地Worker，不读取正文或产生接收承诺。
-- KEYS[1]为原shard；ARGV为source、protocol、FID、seq、executionKey、Node、Startup、epoch、messageId。
-- 返回OK及有界Worker、正常已前进STALE或固定VERIFICATION；没有写入、时钟读取或组操作。
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
    return {'STALE'}
end
if kind ~= 'hash' then
    return {'VERIFICATION'}
end
local fields = {
    {'schedulerQualifier', 128},
    {'protocolVersion', 16},
    {'fanoutId', 32},
    {'seq', 16},
    {'executionKey', 512},
    {'targetNodeIdentity', 257},
    {'targetStartupId', 128},
    {'assignmentEpoch', 16},
    {'inboxMessageId', 41},
    {'assignmentCount', 16},
    {'receiptRetryCount', 16},
    {'state', 32},
    {'workerName', 128}
}
local values = {}
for i, field in ipairs(fields) do
    if redis.call('HSTRLEN', KEYS[1], field[1]) > field[2] then
        return {'VERIFICATION'}
    end
    values[i] = redis.call('HGET', KEYS[1], field[1])
end
-- 来源和稳定身份不是路由提示，跨来源或外来协议必须保持为只读拒绝。
for i = 1, 5 do
    if values[i] ~= ARGV[i] then
        return {'VERIFICATION'}
    end
end
-- assignment已经前进的旧信号不再进入业务路由，正常跳过不产生Unknown。
for i = 6, 9 do
    if values[i] ~= ARGV[i] then
        return {'STALE'}
    end
end
if values[10] ~= '1' or values[11] ~= '0' or (values[12] ~= 'AWAITING_RECEIPT' and values[12] ~= 'RECEIVED') then
    return {'STALE'}
end
if not values[13] or values[13] == '' then
    return {'VERIFICATION'}
end
return {'OK', values[13]}
