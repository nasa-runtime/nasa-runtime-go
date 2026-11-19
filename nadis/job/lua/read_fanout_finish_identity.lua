-- 业务作用：有界只读原根attempt身份，让调用方复算FanoutID后再绑定最终同槽完成校验，旧结果不能被记到另一根attempt。
-- KEYS为本私有Keyspace派生的单根HASH；ARGV为冻结FID、RootRunID和qualifier。
-- 返回规范OK与正int32根attempt，或单项确定拒绝；不读取载荷、改watch或发布任何结果。
if #KEYS ~= 1 or #ARGV ~= 3 then
    return {'LIMIT'}
end
local root = KEYS[1]
-- 根缺席或错型时保留原责任，结果提交不能借只读定位重建另一份根。
if redis.call('TYPE', root).ok ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
-- 完成必须沿原批次、普通根和来源，身份不一致不能退化为按裸键提交。
for index, name in ipairs({'fanoutId', 'rootRunId', 'schedulerQualifier'}) do
    if redis.call('HSTRLEN', root, name) > #ARGV[index] then
        return {'LIMIT'}
    end
    if redis.call('HGET', root, name) ~= ARGV[index] then
        return {'IDENTITY_MISMATCH'}
    end
end
if redis.call('HSTRLEN', root, 'rootAttempt') > 10 then
    return {'LIMIT'}
end
local text = redis.call('HGET', root, 'rootAttempt')
local attempt = text and tonumber(text)
-- 不规范attempt不能作为批次身份，不用缺席、零值或截断数字补出另一根。
if not attempt or not string.match(text, '^[1-9][0-9]*$') or attempt > 2147483647
        or string.format('%.0f', attempt) ~= text then
    return {'STORAGE_MISMATCH'}
end
return {'OK', text}
