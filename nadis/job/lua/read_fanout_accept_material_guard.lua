
if #KEYS ~= 2 or #ARGV ~= 13 then
    return {'LIMIT'}
end

-- currentShard 业务作用：保留原来源、协议与完整字段预算门禁，不在根快照读取之前解释外来参数。
-- 参数说明: 无。
-- 返回：原完整投影、干净缺席或固定拒绝，不取得执行权。
local function currentShard()
-- CURRENT_SHARD
end
