-- 业务作用：只读选取一个待收敛任务，先由调用方复验原分片，再允许后续原子推进。
-- KEYS[1]为原分片reaping SET；返回{JOB,jobName}、{EMPTY}或固定拒绝，不移除标记或读取Run载荷。
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'set' then
    return {'STORAGE_MISMATCH'}
end
local name = redis.call('SRANDMEMBER', KEYS[1])
if not name then
    return {'EMPTY'}
end
if #name > 128 then
    return {'LIMIT'}
end
return {'JOB', name}
