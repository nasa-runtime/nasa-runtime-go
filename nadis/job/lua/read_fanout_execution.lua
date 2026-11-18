-- 业务作用：在共用原子门禁之前封闭只读加载状态，禁止退回首次领取或接收写入路径。
-- packet沿原领取前缀已解码；本片段位于currentClaim内，保留同槽完整证据及原参数坐标。
-- 返回：仅允许明确Loading的既有RUNNING继续复验，其余固定拒绝且不写入。
if packet.Starting ~= true or packet.Loading ~= true or packet.SeenState ~= 'RUNNING' then
    return {'NOT_RUNNING'}
end
