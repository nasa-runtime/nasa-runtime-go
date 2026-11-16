-- 业务作用：在已核对原分片的任务内推进reaping，所有有限队首及扫描页先通过门禁再发布。
-- KEYS与ARGV前三项沿共同4键3参数合同，后续为已选任务、原来源及最大协议；COUNT只作页提示，候选有固定硬上限。
local maxInteger = 9007199254740991
local failure
local selectedJob, checkedPrefix = ARGV[4], ARGV[3]
local checkedJobKey = checkedPrefix .. 'job:' .. selectedJob
local checkedWaitq = checkedPrefix .. 'waitq:' .. selectedJob
local checkedWaiting = checkedPrefix .. 'waiting'
local checkedRunning = checkedPrefix .. 'running'
local checkedFences = checkedPrefix .. 'fences'

-- text 业务作用：只读取有限控制段，任意载荷不能放大预检或进入持久发布材料。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - field：固定控制字段。
-- - limit：允许的最大字节数。
-- 返回：字段文本或缺席nil；超限记录LIMIT并阻止发布。
local function text(key, field, limit)
    if redis.call('HSTRLEN', key, field) > limit then
        failure = 'LIMIT'
        return nil
    end
    return redis.call('HGET', key, field) or nil
end

-- number 业务作用：只允许共同精确整数参与删除fence和租约判断，拒绝舍入形成的错误过期证据。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - field：固定数字字段。
-- - absent：允许缺席的缺省，nil表示必须存在。
-- 返回：精确整数；deletedRevision允许-1，空租约及未使用根字段按明确缺省处理，非法材料记录STORAGE_MISMATCH。
local function number(key, field, absent)
    local value = text(key, field, 16)
    if failure then
        return 0
    end
    if not value or (field == 'leaseUntil' or field == 'rootAttempt' or field == 'createDeadlineAt') and value == '' then
        if absent == nil then
            failure = 'STORAGE_MISMATCH'
            return 0
        end
        return absent
    end
    if field == 'deletedRevision' and value == '-1' then
        return -1
    end
    local result = tonumber(value)
    if not result or result > maxInteger or value ~= '0' and not string.match(value, '^[1-9][0-9]*$') then
        failure = 'STORAGE_MISMATCH'
        return 0
    end
    return result
end

local targets = {
    {KEYS[1], 'set'},
    {KEYS[2], 'zset'},
    {KEYS[3], 'zset'},
    {KEYS[4], 'stream'},
    {checkedJobKey, 'hash'},
    {checkedWaitq, 'zset'},
    {checkedWaiting, 'zset'},
    {checkedRunning, 'hash'},
    {checkedFences, 'hash'}
}
-- 全部固定目标先核对，不能先终态化Run再发现完成索引、队列或游标无法发布。
for _, target in ipairs(targets) do
    local kind = redis.call('TYPE', target[1]).ok
    if kind ~= 'none' and kind ~= target[2] then
        return {'STORAGE_MISMATCH'}
    end
end
if redis.call('SISMEMBER', KEYS[1], selectedJob) == 0 then
    return {'', '0', '0'}
end
local definitionJob = text(checkedJobKey, 'jobName', 128)
local definitionSource = text(checkedJobKey, 'schedulerQualifier', 128)
local checkedJobState = text(checkedJobKey, 'state', 32)
local currentRevision = number(checkedJobKey, 'definitionRevision', nil)
local checkedDeletedRevision = number(checkedJobKey, 'deletedRevision', -1)
if failure then
    return {failure}
end
if definitionJob ~= selectedJob or definitionSource ~= ARGV[5] then
    return {'IDENTITY_MISMATCH'}
end
if currentRevision <= 0 or checkedDeletedRevision > currentRevision
        or (checkedJobState ~= 'ENABLED' and checkedJobState ~= 'DISABLED' and checkedJobState ~= 'PAUSED'
        and checkedJobState ~= 'CONFLICT' and checkedJobState ~= 'DELETED') then
    return {'STORAGE_MISMATCH'}
end
local checkedClock = redis.call('TIME')
local seconds, micros = tonumber(checkedClock[1]), tonumber(checkedClock[2])
if not seconds or not micros or seconds < 0 or micros < 0 or micros >= 1000000
        or seconds ~= math.floor(seconds) or micros ~= math.floor(micros)
        or seconds > math.floor(maxInteger / 1000) then
    return {'CLOCK_MISMATCH'}
end
local checkedNow = seconds * 1000 + math.floor(micros / 1000)
if checkedNow <= 0 or checkedNow > maxInteger - tonumber(ARGV[2]) then
    return {'CLOCK_MISMATCH'}
end
local checkedOccupied = text(checkedRunning, selectedJob, 32)
if failure then
    return {failure}
end
if checkedOccupied and (#checkedOccupied ~= 32 or string.find(checkedOccupied, '[^0-9a-f]')) then
    return {'IDENTITY_MISMATCH'}
end
local knownStates = {
    CREATED = true,
    QUEUED = true,
    BLOCKED = true,
    RUNNING = true,
    RETRY_WAIT = true,
    FANOUT_CREATING = true,
    WAITING_CHILDREN = true,
    SUCCEEDED = true,
    FAILED = true,
    DEAD = true,
    SKIPPED = true,
    CANCELLED = true
}

-- inspectRun 业务作用：在任何终态、弹队或游标发布之前核对有限候选，防止异域记录及错位租约被当作删除资格。
-- 参数说明：
-- - id：原队列或共享索引中的稳定Run身份。
-- - rawScore：原共同精确分数。
-- - mode：queue、visible、leases或waiting固定读取类别。
-- 返回：合法或确实缺席时nil；身份、来源、状态、数字、租约或fence冲突时固定拒绝，不读取载荷。
local function inspectRun(id, rawScore, mode)
    if #id ~= 32 or string.find(id, '[^0-9a-f]') then
        return 'IDENTITY_MISMATCH'
    end
    local score = tonumber(rawScore)
    if not score or score < 0 or score > maxInteger or score ~= math.floor(score) then
        return 'STORAGE_MISMATCH'
    end
    local key = checkedPrefix .. 'run:' .. id
    local kind = redis.call('TYPE', key).ok
    if kind == 'none' then
        return nil
    end
    if kind ~= 'hash' then
        return 'STORAGE_MISMATCH'
    end
    local job = text(key, 'jobName', 128)
    if text(key, 'runId', 32) ~= id or text(key, 'schedulerQualifier', 128) ~= ARGV[5]
            or not job or not string.match(job, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$') then
        return failure or 'IDENTITY_MISMATCH'
    end
    if job ~= selectedJob then
        if mode == 'queue' then
            return 'IDENTITY_MISMATCH'
        end
        return nil
    end
    local worker = text(key, 'workerName', 128)
    local state = text(key, 'state', 32)
    local revision = number(key, 'definitionRevision', nil)
    local protocol = number(key, 'protocolVersion', nil)
    local owner = text(key, 'owner', 386)
    local lease = number(key, 'leaseUntil', 0)
    local attempt = number(key, 'attempt', 0)
    local token = number(key, 'attemptToken', 0)
    local fanout = text(key, 'fanoutId', 32)
    local snapshot = text(key, 'snapshotId', 64)
    local rootAttempt = number(key, 'rootAttempt', 0)
    local createDeadline = number(key, 'createDeadlineAt', 0)
    if failure then
        return failure
    end
    if not worker or not string.match(worker, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
            or not knownStates[state] or revision <= 0 or revision > currentRevision
            or protocol <= 0 or protocol > tonumber(ARGV[6]) or attempt > 2147483647 then
        return 'IDENTITY_MISMATCH'
    end
    local root = state == 'FANOUT_CREATING' or state == 'WAITING_CHILDREN'
    if root then
        if fanout and fanout ~= '' and (#fanout ~= 32 or string.find(fanout, '[^0-9a-f]') or rootAttempt <= 0) then
            return 'IDENTITY_MISMATCH'
        end
        if mode == 'leases' then
            -- 根创建权已经交给跨槽流程，残余普通租约不能绕过桶取消而直接宣告完成。
            return 'STORAGE_MISMATCH'
        end
        if mode == 'waiting' then
            local deadline = createDeadline
            if state == 'WAITING_CHILDREN' then
                deadline = number(key, 'waitDeadlineAt', nil)
            end
            if failure then
                return failure
            end
            -- 旧waiting分数不能提前发出跨槽取消，创建或聚合的当前截止证据必须仍与索引一致。
            if deadline <= 0 or deadline ~= score then
                return 'STORAGE_MISMATCH'
            end
        end
    elseif fanout and fanout ~= '' or snapshot and snapshot ~= '' or rootAttempt ~= 0 then
        return 'IDENTITY_MISMATCH'
    end
    if state == 'RUNNING' then
        local fence = number(checkedFences, selectedJob, nil)
        if failure then
            return failure
        end
        if not owner or owner == '' or lease <= 0 or token <= 0 or attempt <= 0 or fence < token then
            return 'STORAGE_MISMATCH'
        end
        if mode == 'leases' and lease ~= score then
            -- 旧索引不能撤销随后续期的新窗口，HASH与分数必须共同证明当前租约已到期。
            return 'STORAGE_MISMATCH'
        end
    elseif state == 'CREATED' or state == 'QUEUED' or state == 'BLOCKED' or state == 'RETRY_WAIT' then
        if owner and owner ~= '' or lease ~= 0 then
            return 'STORAGE_MISMATCH'
        end
    end
    return nil
end

if checkedOccupied then
    local rejected = inspectRun(checkedOccupied, 0, 'queue')
    if rejected then
        return {rejected}
    end
    local key = checkedPrefix .. 'run:' .. checkedOccupied
    if redis.call('TYPE', key).ok == 'none' then
        -- 串行槽仍有持有者但控制记录缺席，不能凭缺少证据授予另一个队首执行机会。
        return {'STORAGE_MISMATCH'}
    end
    local state = text(key, 'state', 32)
    local revision = number(key, 'definitionRevision', nil)
    if failure then
        return {failure}
    end
    if state == 'RUNNING' and (checkedJobState == 'DELETED' or revision <= checkedDeletedRevision) then
        local lease = number(key, 'leaseUntil', nil)
        local score = tonumber(redis.call('ZSCORE', KEYS[3], checkedOccupied))
        if failure then
            return {failure}
        end
        if not score or score ~= lease then
            -- 失去双份租约证据时保留控制状态，不能跳过真实在途记录后宣布整个删除周期已收敛。
            return {'STORAGE_MISMATCH'}
        end
    end
end
local queueCandidates = redis.call('ZRANGE', checkedWaitq, 0, tonumber(ARGV[1]) + 99, 'WITHSCORES')
for index = 1, #queueCandidates, 2 do
    local rejected = inspectRun(queueCandidates[index], queueCandidates[index + 1], 'queue')
    if rejected then
        return {rejected}
    end
end
local frozenPages = {visible = {}, leases = {}, waiting = {}}
local scans = {
    {KEYS[2], 'reapCursorVisible', 'reapDirtyVisible', 'reapCleanVisible', 'visible'},
    {KEYS[3], 'reapCursorLeases', 'reapDirtyLeases', 'reapCleanLeases', 'leases'},
    {checkedWaiting, 'reapCursorWaiting', 'reapDirtyWaiting', 'reapCleanWaiting', 'waiting'}
}
for _, scan in ipairs(scans) do
    local cursor = text(checkedJobKey, scan[2], 20) or '0'
    if failure then
        return {failure}
    end
    -- Redis游标按原uint64十进制文本传递，不能先经Lua number舍入成另一扫描位置。
    if cursor ~= '0' and not string.match(cursor, '^[1-9][0-9]*$')
            or #cursor > 20 or #cursor == 20 and cursor > '18446744073709551615' then
        return {'STORAGE_MISMATCH'}
    end
    for _, field in ipairs({scan[3], scan[4]}) do
        local flag = text(checkedJobKey, field, 1)
        if failure then
            return {failure}
        end
        if flag and flag ~= '0' and flag ~= '1' then
            return {'STORAGE_MISMATCH'}
        end
    end
    local total = 0
    for iteration = 1, 8 do
        local page = redis.call('ZSCAN', scan[1], cursor, 'COUNT', 500)
        local members = page[2]
        total = total + #members / 2
        if #members % 2 ~= 0 or total > 8192 then
            return {'LIMIT'}
        end
        for index = 1, #members, 2 do
            local rejected = inspectRun(members[index], members[index + 1], scan[5])
            if rejected then
                return {rejected}
            end
        end
        frozenPages[scan[5]][#frozenPages[scan[5]] + 1] = page
        cursor = page[1]
        if cursor == '0' then
            break
        end
    end
end
local jobName = ARGV[4]
local time = checkedClock
local now = checkedNow
local prefix = ARGV[3]
local jobKey = prefix .. 'job:' .. jobName
local waitqKey = prefix .. 'waitq:' .. jobName
local waitingKey = prefix .. 'waiting'
local runningKey = prefix .. 'running'
local jobState = redis.call('HGET', jobKey, 'state')
local deletedRevision = tonumber(redis.call('HGET', jobKey, 'deletedRevision') or '-1')
local batch = tonumber(ARGV[1])
local reaped = 0
local pendingRound = 0
local fanoutRequests = {}
local fanoutSeen = {}
local handoffQueued = false

-- usedBudget 业务作用：终态和待跨槽取消共用同一批次预算，单轮不能通过另一种结果绕过上限。
-- 参数说明: 无。
-- 返回：本轮已使用的终态及唯一跨槽请求总数。
local function usedBudget()
    return reaped + math.floor(#fanoutRequests / 3)
end

-- fenced 业务作用：只让当前删除fence覆盖的旧Run进入删除终态，确实缺席记录只允许清理队列坐标。
-- 参数说明：
-- - runKey：已预检的原同槽Run键。
-- 返回：当前定义删除或修订在fence内时为真；不据此证明其它进程的业务已退出。
local function fenced(runKey)
    if redis.call('EXISTS', runKey) == 0 then
        return true
    end
    return jobState == 'DELETED'
            or tonumber(redis.call('HGET', runKey, 'definitionRevision') or '0') <= deletedRevision
end

-- terminalState 业务作用：识别已完成事实，残余索引不能把成功或失败重新改写为取消。
-- 参数说明：
-- - state：已预检的原Run状态。
-- 返回：五种共同终态为真，其余为假。
local function terminalState(state)
    return state == 'SUCCEEDED' or state == 'FAILED' or state == 'DEAD'
            or state == 'SKIPPED' or state == 'CANCELLED'
end

local handoff

-- terminate 业务作用：在删除fence与过期门禁已成立后发布取消终态、释放实际串行槽并登记共同完成事实。
-- 参数说明：
-- - runId：原同槽稳定Run身份。
-- - runKey：已预检的控制HASH。
-- - expiredLease：是否由真实过期租约推进，决定保留LEASE_EXPIRED归因。
-- 返回：本轮终态计数增加，原索引解除并设置保留期；不强停旧业务或关闭跨槽桶。
local function terminate(runId, runKey, expiredLease)
    redis.call('HSET', runKey, 'state', 'CANCELLED', 'finishedAt', now, 'resultCode', 'JOB_DELETED')
    -- 租约到期后被撤权的 attempt 保留 LEASE_EXPIRED 归因：它属于"从未成功完成"的推进异常
    if expiredLease then
        redis.call('HSET', runKey, 'errorType', 'LEASE_EXPIRED')
    end
    redis.call('ZREM', KEYS[2], runId)
    redis.call('ZREM', KEYS[3], runId)
    redis.call('ZREM', waitingKey, runId)
    -- 崩溃的 owner 可能仍占串行槽；撤权后必须在同一原子段内把槽位交给
    -- 第一个 fence 外的 BLOCKED 成员，否则新修订号的执行实例会永久等待。
    local releasedSlot = false
    if redis.call('HGET', runningKey, jobName) == runId then
        redis.call('HDEL', runningKey, jobName)
        releasedSlot = true
    end
    redis.call('XADD', KEYS[4], 'MAXLEN', '~', 100000, '*',
            'runId', runId, 'state', 'CANCELLED', 'resultCode', 'JOB_DELETED')
    redis.call('PEXPIRE', runKey, tonumber(ARGV[2]))
    reaped = reaped + 1
    if releasedSlot and handoff then
        handoff()
    end
end

-- 槽位移交与本轮收敛共用 batch 预算，且单次最多扫过 100 个队首。旧成员终态化后
-- 继续向后寻找；遇到新修订号成员时，只在槽位仍空闲时转为 QUEUED。
-- handoff 业务作用：只在真实释放槽后寻找首个fence外队首，队首处理与本轮收敛共用预算。
-- 参数说明: 无。
-- 返回：队列空、已找到有效队首或仍由其它Run持槽时为真；固定步数或批次耗尽时保留后续推进责任。
handoff = function()
    local remaining = batch - usedBudget()
    if remaining <= 0 then
        return false
    end
    local limit = math.min(100, remaining)
    for index = 1, limit do
        local entry = redis.call('ZPOPMIN', waitqKey, 1)
        if not entry[1] then
            return true
        end
        local runId = entry[1]
        local runKey = prefix .. 'run:' .. runId
        if redis.call('HGET', runKey, 'state') == 'BLOCKED' then
            if fenced(runKey) then
                terminate(runId, runKey, false)
            elseif not redis.call('HGET', runningKey, jobName) then
                handoffQueued = true
                redis.call('HSET', runKey, 'state', 'QUEUED', 'nextVisibleAt', now)
                redis.call('ZADD', KEYS[2], now, runId)
                return true
            else
                redis.call('ZADD', waitqKey, entry[2], runId)
                return true
            end
        end
        if reaped >= batch then
            break
        end
    end
    return redis.call('ZCARD', waitqKey) == 0
end

-- waitq按逻辑时刻处理旧存量；更高修订的终态或缺席队首只清坐标，首个有效新队首仍保持持有者门禁。
local waitqClean = false
for index = 1, batch do
    if handoffQueued then
        -- 已开放首个新队首后不能在同轮开放第二个，串行顺序仍由该队首领取和完成推进。
        waitqClean = true
        break
    end
    if usedBudget() >= batch then
        break
    end
    local entry = redis.call('ZPOPMIN', waitqKey, 1)
    if not entry[1] then
        waitqClean = true
        break
    end
    local runKey = prefix .. 'run:' .. entry[1]
    local state = redis.call('HGET', runKey, 'state')
    -- 终态或缺席队首已无可执行事实，只解除坐标，不能因新修订而把它重新排回队首。
    if state and not terminalState(state) and not fenced(runKey) then
        -- 旧 owner 已被收敛且槽位空闲时，reaper 承担最后一次队首唤醒；
        -- 槽位仍有主时保留原顺序，由真正的 owner 结束后移交。
        if state == 'BLOCKED'
                and not redis.call('HGET', runningKey, jobName) then
            redis.call('HSET', runKey, 'state', 'QUEUED', 'nextVisibleAt', now)
            redis.call('ZADD', KEYS[2], now, entry[1])
        else
            redis.call('ZADD', waitqKey, entry[2], entry[1])
        end
        waitqClean = true
        break
    end
    if state == 'BLOCKED' or state == 'QUEUED' or state == 'RETRY_WAIT' then
        terminate(entry[1], runKey, false)
    end
end
if not waitqClean and redis.call('ZCARD', waitqKey) == 0 then
    waitqClean = true
end

-- 已持久终态但遗留串行槽属于可确认的半完成控制发布；先复验同一坐标再释放，不能重写业务结果。
local staleOwner = redis.call('HGET', runningKey, jobName)
if staleOwner then
    local staleKey = prefix .. 'run:' .. staleOwner
    if terminalState(redis.call('HGET', staleKey, 'state'))
            and redis.call('HGET', runningKey, jobName) == staleOwner then
        redis.call('HDEL', runningKey, jobName)
        handoff()
    end
end

-- 共享索引的游标接力扫描：游标与周期 pending 标志持久在任务 HASH，跨轮从上次位置继续；
-- ZSCAN 保证全程存在的成员至少返回一次，配合"成员只减不增"的 fence 不变量，
-- 完整周期（游标回 0）无 pending 即可判定该索引对本任务归零。
-- scanIndex 业务作用：只使用同一原子段已预检的有限页推进持久游标，完整周期无待办才确认该索引收敛。
-- 参数说明：
-- - zsetKey：原分片共享索引。
-- - cursorField：任务HASH中的当前扫描游标。
-- - dirtyField：本周期尚有待推进成员的标志。
-- - cleanField：完整周期已收敛标志。
-- - mode：visible、leases或waiting固定类别。
-- 返回：本轮最后游标；截断页或待跨槽请求保留dirty及reaping，不能把未检查成员跳过为已归零。
local function scanIndex(zsetKey, cursorField, dirtyField, cleanField, mode)
    local cursor = redis.call('HGET', jobKey, cursorField) or '0'
    for iteration = 1, 8 do
        if usedBudget() >= batch then
            break
        end
        local scan = frozenPages[mode][iteration]
        if not scan then
            break
        end
        cursor = scan[1]
        local members = scan[2]
        local pageComplete = true
        for index = 1, #members, 2 do
            if usedBudget() >= batch then
                pageComplete = false
                break
            end
            local runId = members[index]
            local score = tonumber(members[index + 1])
            local runKey = prefix .. 'run:' .. runId
            -- 前序终态可能已移除此成员，冻结页不能重新推进已解除的坐标或覆盖随后改变的分数。
            local currentScore = redis.call('ZSCORE', zsetKey, runId)
            if currentScore and tonumber(currentScore) == score then
                if mode == 'waiting' and redis.call('EXISTS', runKey) == 0 then
                    -- 对账索引指向已消失 Run 的残留成员直接清除
                    redis.call('ZREM', zsetKey, runId)
                elseif redis.call('HGET', runKey, 'jobName') == jobName and fenced(runKey) then
                    local state = redis.call('HGET', runKey, 'state')
                    if terminalState(state) then
                        -- 已有终态只清当前残余坐标，不覆盖真实业务结果或重复追加完成事件。
                        redis.call('ZREM', zsetKey, runId)
                    elseif mode == 'leases' then
                        if score <= now then
                            terminate(runId, runKey, true)
                        else
                            -- 未到期租约按"允许当前 attempt 完成"保留，本周期不得判定归零
                            redis.call('HSET', jobKey, dirtyField, '1')
                            pendingRound = pendingRound + 1
                        end
                    elseif state == 'QUEUED' or state == 'RETRY_WAIT' or state == 'BLOCKED' then
                        terminate(runId, runKey, false)
                    elseif mode == 'waiting' and (state == 'FANOUT_CREATING' or state == 'WAITING_CHILDREN') then
                        if score <= now then
                            local fanoutId = redis.call('HGET', runKey, 'fanoutId') or ''
                            if fanoutId == '' then
                                -- 缺少跨 slot 定位证据时已无可取消的桶，截止点后直接收敛普通根。
                                terminate(runId, runKey, false)
                            else
                                -- Lua 不能在 Cluster 中跨 slot 改写 Fanout 桶；保留 waiting 与 reaping 门禁，
                                -- 由运行时 control loop 先关闭桶内新 attempt，桶终态后再幂等回填普通根。
                                if not fanoutSeen[runId] then
                                    table.insert(fanoutRequests, runId)
                                    table.insert(fanoutRequests, fanoutId)
                                    table.insert(fanoutRequests, redis.call('HGET', runKey, 'rootAttempt') or '0')
                                    fanoutSeen[runId] = true
                                end
                                redis.call('HSET', jobKey, dirtyField, '1')
                                pendingRound = pendingRound + 1
                            end
                        else
                            -- 在飞 Fanout 在持久截止点前仍可自然完成，删除不伪造已停止事实。
                            redis.call('HSET', jobKey, dirtyField, '1')
                            pendingRound = pendingRound + 1
                        end
                    elseif not state then
                        redis.call('ZREM', zsetKey, runId)
                    else
                        redis.call('HSET', jobKey, dirtyField, '1')
                        pendingRound = pendingRound + 1
                    end
                end
            end
        end
        if not pageComplete then
            -- ZSCAN 的 COUNT 是返回量提示而不是硬上限；页内到达终态化预算后立即停止。
            -- 本页未处理的成员可能已被游标跨过，因此本周期必须记为未完成，等游标回到
            -- 起点后再用新周期覆盖，不得沿用 clean 结论撤销收敛门禁。
            redis.call('HSET', jobKey, dirtyField, '1', cleanField, '0')
            break
        elseif cursor == '0' then
            -- 周期结算：整周期未出现 pending 即 clean；被终态化的成员已经离开索引，不计入
            redis.call('HSET', jobKey, cleanField,
                    (redis.call('HGET', jobKey, dirtyField) or '0') == '0' and '1' or '0')
            redis.call('HDEL', jobKey, dirtyField)
            break
        end
    end
    redis.call('HSET', jobKey, cursorField, cursor)
    return cursor
end

scanIndex(KEYS[2], 'reapCursorVisible', 'reapDirtyVisible', 'reapCleanVisible', 'visible')
scanIndex(KEYS[3], 'reapCursorLeases', 'reapDirtyLeases', 'reapCleanLeases', 'leases')
scanIndex(waitingKey, 'reapCursorWaiting', 'reapDirtyWaiting', 'reapCleanWaiting', 'waiting')

local allClean = waitqClean
        and (redis.call('HGET', jobKey, 'reapCleanVisible') or '0') == '1'
        and (redis.call('HGET', jobKey, 'reapCleanLeases') or '0') == '1'
        and (redis.call('HGET', jobKey, 'reapCleanWaiting') or '0') == '1'
local remainingOwner = redis.call('HGET', runningKey, jobName)
if remainingOwner and fenced(prefix .. 'run:' .. remainingOwner) then
    -- 旧fence内尚有非终态持有者时保留删除周期，即使异常索引为空也不能声称存量已归零。
    allClean = false
    pendingRound = pendingRound + 1
end
if allClean then
    redis.call('SREM', KEYS[1], jobName)
    redis.call('HDEL', jobKey, 'reapCursorVisible', 'reapCursorLeases', 'reapCursorWaiting',
            'reapCleanVisible', 'reapCleanLeases', 'reapCleanWaiting',
            'reapDirtyVisible', 'reapDirtyLeases', 'reapDirtyWaiting')
end
local active = (not allClean or reaped > 0 or pendingRound > 0) and '1' or '0'
local response = {jobName, tostring(reaped), active}
for _, value in ipairs(fanoutRequests) do
    table.insert(response, value)
end
return response
