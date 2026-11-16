-- 业务作用：有界只读核对已存在的布局marker，读取执行材料或恢复索引时不能补建或替换来源合同。
-- KEYS[1]为原单key marker，ARGV[1]为冻结指纹；返回OK、ABSENT、MISMATCH或LIMIT，不返回存储正文。
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
    return {'ABSENT'}
end
if kind ~= 'string' then
    return {'MISMATCH'}
end
-- 在读取正文前限制marker大小，异常共享状态不能放大本次只读调用的响应或分配。
if redis.call('STRLEN', KEYS[1]) > 2048 then
    return {'LIMIT'}
end
-- 不同指纹意味着冻结解释合同已不成立，读取不能替宿主采用另一份来源参数。
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
    return {'MISMATCH'}
end
return {'OK'}
