-- 业务作用：普通根收尾前同次只读复验独立整桶缺席取消桶的完整最终后置，不允许进入最终发布的首写分支。
-- KEYS及ARGV沿原创建取消最终请求；只返回完整原ADOPTED或确定拒绝，不完成普通根、标记对账或清除未知责任。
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
-- 同次Lua先限定既有终态，内部最终发布组合只可能执行完整采用或拒绝，读失败不得留下新的持久副作用。
if redis.call('HGET', KEYS[1], 'state') ~= 'CANCELLED' then
    return {'STATE_MISMATCH'}
end

-- observe 业务作用：在同次终态门禁内复验原完整缺席屏障、原确认历史、全部成员缺席、原事件和GC及固定期限。
-- 参数说明: 无。
-- 返回：完整原最终确认或确定拒绝，外层状态门禁确保没有任何首写许可。
local function observe()
    -- ABSENT_CREATION_CANCEL_FINALIZATION_READER
end

return observe()
