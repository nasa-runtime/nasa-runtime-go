-- 业务作用：在普通根收尾前只读复验原取消桶的全部最终后置，不允许重新进入最终发布的首写路径。
-- KEYS和ARGV保持原最终取消请求的7+N键及25参数；返回原完整ADOPTED确认或单项拒绝。
-- 取消桶的持久终态仅作为跨槽收尾前提，不完成普通根、不标记对账或证明旧业务真实退出。
local kind = redis.call('TYPE', KEYS[1]).ok
if kind == 'none' then
    return {'NOT_FOUND'}
end
if kind ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
if redis.call('HSTRLEN', KEYS[1], 'state') > 32 then
    return {'LIMIT'}
end
-- 同次Lua内先限定已取消终态，后续复用的完整最终脚本只可能走只读采用或拒绝分支。
if redis.call('HGET', KEYS[1], 'state') ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end

-- observe 业务作用：在同一原子观察内核对原最终意图、固定时刻、全部分片和索引、原事件及GC。
-- 参数说明: 无。
-- 返回：完整原最终确认或确定拒绝；外层终态门禁保证本次复验不发布任何业务状态。
local function observe()
    -- CANCEL_FINALIZATION_READER
end

return observe()
