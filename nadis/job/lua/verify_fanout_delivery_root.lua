-- 业务作用：只允许完整既有WAITING_CHILDREN进入普通根采用验证，投递证明不能重新转换普通根。
-- KEYS和ARGV沿普通根等待的完整九键三十七参数；本前置门禁之后只可能进入原只读采用分支。
-- 拒绝不改变根或索引，后续完整来源、删除取消、fence、槽、租约和固定等待窗口仍须全部成立。
if #KEYS ~= 9 or #ARGV ~= 37 then
    return {'LIMIT'}
end
if redis.call('TYPE', KEYS[1]).ok ~= 'hash' then
    return {'STORAGE_MISMATCH'}
end
-- 保护门禁必须先于任何可转换分支，普通根回到创建态时不能借投递证明重新开放等待。
if redis.call('HSTRLEN', KEYS[1], 'state') > 32
        or redis.call('HGET', KEYS[1], 'state') ~= 'WAITING_CHILDREN' then
    return {'STATE_MISMATCH'}
end
