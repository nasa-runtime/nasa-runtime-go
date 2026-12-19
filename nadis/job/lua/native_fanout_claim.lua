-- 业务作用：在同次 Lua 内重验完整原生提交与所有分片，再进入当前接收、执行或结算操作。
-- KEYS 为当前操作键和原生桶键，ARGV 追加原长度、提交事件、时刻、维护期望状态、冻结坐标及其参数个数。
-- 返回原操作回执。证据部分缺失、半发布或跨批次时拒绝进入写路径。

-- nativeBucket 业务作用：复用原生首投的只读判断，避免先读后写之间出现分片交接或计数漂移。
-- 参数说明：
-- - KEYS：由同一冻结快照派生的原桶和物理分片键。
-- - ARGV：受检的完整原生桶参数。
-- 返回：当前提交事件与实际分片投递范围，不写入任何键。
local function nativeBucket(KEYS, ARGV)
-- NATIVE_BUCKET
end
local count = tonumber(ARGV[#ARGV])
if not count or count < 30 or count > 10265 or count + 6 >= #ARGV then
    return {'LIMIT'}
end
local offset = #ARGV - count - 6
local size = tonumber(ARGV[offset + 1])
if not size or size <= 0 or size >= #KEYS or tonumber(ARGV[offset + 2]) ~= offset then
    return {'LIMIT'}
end
local originalKeys, originalArgs = {}, {}
for i = size + 1, #KEYS do
    originalKeys[i - size] = KEYS[i]
end
for i = 1, count do
    originalArgs[i] = ARGV[offset + 5 + i]
end
local bucketRoot = originalKeys[1]
-- 其它分片可在本次执行期间继续首投。只允许同一快照的前缀单调前进，新增收件仍须完整复验。
if redis.call('TYPE', bucketRoot).ok ~= 'hash' or redis.call('HSTRLEN', bucketRoot, 'deliveryCursor') > 16 then
    return {'STORAGE_MISMATCH'}
end
local current = redis.call('HGET', bucketRoot, 'deliveryCursor')
if not tonumber(current) or not tonumber(originalArgs[12]) or tonumber(current) < tonumber(originalArgs[12]) then
    return {'STORAGE_MISMATCH'}
end
originalArgs[12] = current
-- 维护请求的观察可能在同槽复验前被真正的领取或完成取代。此时不再移动旧索引。
local expected = ARGV[offset + 5]
if expected ~= '' and redis.call('HGET', KEYS[1], 'state') ~= expected then
    return {'STALE'}
end
local observed = nativeBucket(originalKeys, originalArgs)
if observed[1] ~= 'OK' or observed[5] ~= ARGV[offset + 3] or observed[3] ~= ARGV[offset + 4]
        or tonumber(observed[3]) >= tonumber(observed[4]) then
    return {'STORAGE_MISMATCH'}
end
local nativeEvidence = {
    root = bucketRoot,
    event = observed[5],
    committed = observed[3],
    keys = originalKeys
}
local KEYS, ARGV = {unpack(KEYS, 1, size)}, {unpack(ARGV, 1, offset)}
