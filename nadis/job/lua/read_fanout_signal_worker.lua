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
local assignmentCount = tonumber(values[10])
local epoch = tonumber(ARGV[8])
local receiptRetries = tonumber(values[11])
-- 当前累计分配数须能由原首投和本代次解释，伪造计数不能把读到的 Worker 交给业务流程。
-- 回执重发可以继续服务零代次的同一消息；原截止、历史和接收权由后续同槽确认。
if not epoch or not assignmentCount or assignmentCount < 1 or assignmentCount > 2147483647
        or string.format('%.0f', assignmentCount) ~= values[10] or assignmentCount - 1 > epoch
        or not receiptRetries or receiptRetries < 0 or receiptRetries > 2147483647
        or string.format('%.0f', receiptRetries) ~= values[11]
        or (values[12] ~= 'AWAITING_RECEIPT' and values[12] ~= 'RECEIVED') then
    return {'STALE'}
end
if not values[13] or values[13] == '' then
    return {'VERIFICATION'}
end
return {'OK', values[13]}
