-- inspectUncommittedCancellation 业务作用：核对从未开放执行的整个原生取消范围，并选择仍需取消的真实分片。
-- 参数说明：
-- - snapshot：原生冻结快照的身份。
-- - now：本桶已经验证的当前时刻。
-- - cursor：已持久核销的逻辑位置数。
-- - total：原逻辑范围长度。
-- - built：原根登记的已建物理分片数。
-- - reason：已关闭原根保存的取消原因。
-- - executionStart：原控制参数中第一个分片执行身份的下标。
-- - cleaned：已对账回收的逻辑前缀长度。回收前为零。
-- 返回：确切拒绝，或以原位置索引的尚未取消物理键；旧占位与真缺席都不生成新分片。
local function inspectUncommittedCancellation(snapshot, now, cursor, total, built, reason, executionStart, cleaned)
    local realCount, actions = 0, {}
    for seq = 0, total - 1 do
        local shard = KEYS[8 + seq]
        local coordinate = tostring(seq)
        local member = ARGV[1] .. ':' .. coordinate
        if redis.call('ZSCORE', receipts, member) or redis.call('ZSCORE', ready, member) or redis.call('ZSCORE', leases, member) then
            -- 尚未提交的范围不能持有实际执行索引，不能以空位置解释未决权威。
            return 'UNSETTLED'
        end
        local shardKind = redis.call('TYPE', shard).ok
        if seq < cleaned and shardKind ~= 'none' then
            -- 旧游标宣称已回收的位置仍有实物，末批不能销毁唯一原根责任。
            return 'UNSETTLED'
        end
        if shardKind == 'hash' then
            local state = field(shard, 'state', 32)
            local finished = integer(field(shard, 'finishedAt', 16))
            local previous = seq < cursor
            if previous and (state ~= 'CANCELLED' or not finished or finished <= 0 or finished > now
                    or field(shard, 'resultCode', 16) ~= 'CANCELLED' or field(shard, 'errorType', 4096) ~= reason
                    or field(shard, 'owner', 0) ~= '' or field(shard, 'leaseUntil', 0) ~= '') then
                return 'RECORD'
            end
            if not previous and (state ~= 'AWAITING_RECEIPT' or field(shard, 'finishedAt', 16)) then
                return 'RECORD'
            end
            local storedID = field(shard, 'fanoutId', 32)
            if previous and not storedID then
                -- 旧运行时可能为未建位置写入最小终态。只采用确切形态，不把它计作实际建立分片。
                if redis.call('HLEN', shard) ~= 6 then
                    return 'RECORD'
                end
            else
                local expected = {ARGV[1], ARGV[2], snapshot, ARGV[6], ARGV[7], coordinate, coordinate, ARGV[executionStart + seq], '0', '1', '0'}
                local names = {'fanoutId', 'rootRunId', 'snapshotId', 'schedulerQualifier', 'shardTotal', 'seq', 'shardIndex',
                    'executionKey', 'assignmentEpoch', 'assignmentCount', 'attempt'}
                for i, name in ipairs(names) do
                    if field(shard, name, #expected[i]) ~= expected[i] then
                        return 'RECORD'
                    end
                end
                for _, name in ipairs({'owner', 'leaseUntil', 'inboxMessageId', 'attemptToken', 'startVisibleAt', 'receiptDeadlineAt'}) do
                    if redis.call('HSTRLEN', shard, name) > 0 then
                        return 'RECORD'
                    end
                end
                realCount = realCount + 1
                if not previous then
                    actions[seq + 1] = shard
                end
            end
        elseif shardKind ~= 'none' then
            return 'RECORD'
        end
    end
    -- 已完成回收的前缀至多曾包含同样数量的真实分片，现有余量必须与原创建计数相容。
    if oversized or realCount > built or realCount < built - cleaned then
        return 'RECORD'
    end
    return nil, actions
end
