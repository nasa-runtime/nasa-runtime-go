-- 业务作用：在同一 Fanout 桶重新核对到期批次，并按原游标释放确知的分片及 inbox 消息。
-- KEYS 依次为读观察原键、三个分片索引和分片 inbox。ARGV 附带原消息见证、观察时刻及批次意图。
-- 返回：当前批次的删除数、下一游标和 Redis 时刻，或者确定的零写拒绝。

local count = tonumber(ARGV[12])
if not count or count < 0 or count > 1024 or count % 1 ~= 0 or #KEYS ~= 6 + 2 * count or #ARGV ~= 15 + 8 * count then
    return {'LIMIT'}
end
local base = 12 + count
local root, group, intent = KEYS[1], ARGV[base + 1], ARGV[#ARGV]
if group ~= 'redis-job-fanout' or #intent ~= 64 or string.find(intent, '[^0-9a-f]') then
    return {'STORAGE_MISMATCH'}
end

-- observe 业务作用：在真正删除所在的 Redis 命令内重新取得原清理证据，封闭并发游标变化窗口。
-- 参数说明：
-- - KEYS：原根、到期索引及冻结批次中的原分片。
-- - ARGV：只读合同所需的根、游标及分片身份参数。
-- 返回：原观察形状，任一失败在开始写入前退出。
local function observe(KEYS, ARGV)
    -- CLEANUP_OBSERVATION
end

local proof = observe({unpack(KEYS, 1, 3 + count)}, {unpack(ARGV, 1, base)})
if proof[1] ~= 'OK' then
    return proof
end
local seenAt = tonumber(ARGV[base + 2])
if not seenAt or seenAt < tonumber(ARGV[10]) or tonumber(proof[2]) < seenAt then
    return {'CLOCK_MISMATCH'}
end
for index = 4 + count, 6 + count do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if kind ~= 'zset' and kind ~= 'none' then
        return {'STORAGE_MISMATCH'}
    end
end

-- inboxGroups 业务作用：识别可以确认的自有组和可能依赖原消息的其它组。
-- 参数说明：
-- - inbox：类型已核对的原目标 Stream。
-- 返回：自有组和共享状态，组字段异常或组数超限时为 nil，整批在写入前拒绝。
local function inboxGroups(inbox)
    local groups = redis.call('XINFO', 'GROUPS', inbox)
    if type(groups) ~= 'table' or #groups > 1024 then
        return nil
    end
    local owned, shared = false, false
    for _, row in ipairs(groups) do
        local name
        for i = 1, #row, 2 do
            if row[i] == 'name' then
                name = row[i + 1]
            end
        end
        if type(name) ~= 'string' then
            return nil
        end
        if name == group then
            owned = true
        else
            shared = true
        end
    end
    return {
        owned = owned,
        shared = shared,
    }
end

local dispositions, groupsByInbox = {}, {}
for i, row in ipairs(proof[3]) do
    local from = base + 2 + (i - 1) * 7
    for j, value in ipairs(row) do
        if value ~= ARGV[from + j] then
            -- 原分片或消息绑定变化后须重新读计划，不沿原 inbox 坐标写入。
            return {'STALE'}
        end
    end
    local inbox, messageId = KEYS[6 + count + i], row[4]
    if messageId ~= '' then
        local kind = redis.call('TYPE', inbox).ok
        if kind ~= 'stream' and kind ~= 'none' then
            return {'STORAGE_MISMATCH'}
        end
        if kind == 'stream' then
            local messages = redis.call('XRANGE', inbox, messageId, messageId, 'COUNT', 1)
            if #messages > 0 then
                local expected = {
                    fanoutId = ARGV[1],
                    seq = row[1],
                    assignmentEpoch = row[2],
                    shardRunId = ARGV[from + 7],
                    schedulerQualifier = ARGV[2],
                }
                local found = messages[1]
                if found[1] ~= messageId or #found[2] ~= 10 then
                    return {'MESSAGE_MISMATCH'}
                end
                for j = 1, #found[2], 2 do
                    local name, value = found[2][j], found[2][j + 1]
                    if expected[name] ~= value then
                        return {'MESSAGE_MISMATCH'}
                    end
                    expected[name] = nil
                end
                local groups = groupsByInbox[inbox]
                if not groups then
                    groups = inboxGroups(inbox)
                    if not groups then
                        return {'STORAGE_MISMATCH'}
                    end
                    groupsByInbox[inbox] = groups
                end
                dispositions[i] = {
                    inbox = inbox,
                    id = messageId,
                    groups = groups,
                }
            end
        end
    end
end

-- 先发布原意图与 CLEANING 围栏；中断后其它运行时也不能将半成批次当成可回收的普通终态。
redis.call('HSET', root, 'state', 'CLEANING', 'fanoutCleanupIntent', intent)
for i, row in ipairs(proof[3]) do
    local release = dispositions[i]
    if release then
        -- 只有完整正文能证明同一个 Stream ID 的归属；只确认自有组，不影响外组的 PEL。
        if release.groups.owned then
            redis.call('XACK', release.inbox, group, release.id)
        end
        if not release.groups.shared then
            redis.call('XDEL', release.inbox, release.id)
        end
    end
    local member = ARGV[1] .. ':' .. row[1]
    for index = 4 + count, 6 + count do
        redis.call('ZREM', KEYS[index], member)
    end
    redis.call('DEL', KEYS[3 + i])
end
for inbox, groups in pairs(groupsByInbox) do
    if groups.owned and not groups.shared and redis.call('XLEN', inbox) == 0 then
        local pending = redis.call('XPENDING', inbox, group, '-', '+', 1)
        -- 原 Stream 的最后一条已证明消息退出后，仍有待确认项就保留原组和序号空间。
        if #pending == 0 then
            redis.call('DEL', inbox)
        end
    end
end

local nextCursor = tonumber(ARGV[9]) + count
if nextCursor < tonumber(ARGV[8]) then
    -- 分片和索引全部清理后，才同时发布下一游标、完成标记及原终态。
    redis.call('HSET', root, 'cleanupCursor', tostring(nextCursor), 'fanoutCleanupCompleted', intent, 'state', ARGV[7])
    return {'OK', tostring(count), tostring(nextCursor), proof[2]}
end
-- 末批先移除本根的两个索引，最后删除根；中断前仍能从原根定位未决意图。
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('DEL', root)
return {'COMPLETED', tostring(count), tostring(nextCursor), proof[2]}
