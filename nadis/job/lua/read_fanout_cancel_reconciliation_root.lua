-- 业务作用：只读核对取消对账所需的普通根持久完成事实，保留原交接历史而不重新控制已继续运行的后继。
-- KEYS为原run/waiting/running/visible/waitq/completion/definition/fences/leases；ARGV为原37控制、11业务参数及完整已知完成历史。
-- 返回OK、当前时刻与原交接见证摘要，或固定拒绝；不写状态、补索引、重放交接或开放桶回收。
local maximum = 9007199254740991
if #KEYS ~= 9 or #ARGV ~= 61 or (ARGV[61] ~= 'FANOUT_CREATING' and ARGV[61] ~= 'WAITING_CHILDREN')
        or (ARGV[50] ~= 'CANCELLED' and ARGV[50] ~= 'FAILED') then
    return {'LIMIT'}
end
for _, index in ipairs({1, 2, 3, 8, 9, 11}) do
    if ARGV[index] ~= ARGV[index + 37] then
        return {'IDENTITY_MISMATCH'}
    end
end
local types = {'hash', 'zset', 'hash', 'zset', 'zset', 'stream', 'hash', 'hash', 'zset'}
-- 已完成的根仍须有实际控制与事件证据，缺席或即将消失的共享控制不能被解释为完成。
for index, expected in ipairs(types) do
    local kind = redis.call('TYPE', KEYS[index]).ok
    if kind ~= expected and kind ~= 'none' then
        return {'STORAGE_MISMATCH'}
    end
    if (index == 1 or index == 6 or index == 7 or index == 8) and kind == 'none' then
        return {'STORAGE_MISMATCH'}
    end
    if index ~= 1 and kind ~= 'none' and redis.call('PTTL', KEYS[index]) ~= -1 then
        return {'RETENTION_LIMIT'}
    end
end
local root, failure, used = KEYS[1], nil, 0

-- field 业务作用：限定普通根合同、业务结果和交接见证的累计读取，损坏字段不能扩张只读原子段。
-- 参数说明：
-- - key：已确认类型的固定HASH。
-- - name：明确的合同或控制字段。
-- - limit：该字段允许读取的最大字节数。
-- 返回：原文本或缺席nil；超过独立或累计4MiB预算时记录LIMIT，不读取正文。
local function field(key, name, limit)
    local length = redis.call('HSTRLEN', key, name)
    if length > limit or length > 4194304 - used then
        failure = 'LIMIT'
        return nil
    end
    used = used + length
    return redis.call('HGET', key, name) or nil
end

-- number 业务作用：只让规范持久整数参与完成、租约历史和fence核对，歧义数字不能形成完成证据。
-- 参数说明：
-- - key：已核对类型的HASH。
-- - name：固定整数控制字段。
-- - absent：明确允许缺席时的缺省值，nil表示必须存在。
-- 返回：共同精确整数；deletedRevision允许-1，非法材料记录STORAGE_MISMATCH。
local function number(key, name, absent)
    local text = field(key, name, 16)
    if not text and absent ~= nil then
        return absent
    end
    if name == 'deletedRevision' and text == '-1' then
        return -1
    end
    local value = text and tonumber(text)
    if not value or value > maximum or (text ~= '0' and not string.match(text, '^[1-9][0-9]*$')) then
        failure = failure or 'STORAGE_MISMATCH'
        return 0
    end
    return value
end

-- clock 业务作用：将本次只读时刻限制在共同精确纪元范围，回退或非法时钟不能形成可用于下一阶段的观察。
-- 参数说明: 无。
-- 返回：规范正毫秒；异常返回nil，不产生持久副作用。
local function clock()
    local stamp = redis.call('TIME')
    local seconds, micros = tonumber(stamp[1]), tonumber(stamp[2])
    if not seconds or not micros or seconds < 0 or seconds ~= math.floor(seconds)
            or micros < 0 or micros >= 1000000 or micros ~= math.floor(micros)
            or seconds > math.floor(maximum / 1000) then
        return nil
    end
    local now = seconds * 1000 + math.floor(micros / 1000)
    if now <= 0 or now > maximum then
        return nil
    end
    return now
end

local entered = clock()
if not entered or entered < tonumber(ARGV[55]) then
    return {'CLOCK_MISMATCH'}
end
-- 只承认原已确认结果对应的普通终态，缺席或另一状态不能被取消桶的历史替代。
if field(root, 'state', 32) ~= ARGV[50] then
    return {failure or (ARGV[61] == 'FANOUT_CREATING' and 'NOT_CREATING' or 'NOT_WAITING')}
end
local exact = {
    {'runId', 1, 32},
    {'jobName', 8, 128},
    {'workerName', 28, 128},
    {'schedulerQualifier', 29, 128},
    {'definitionRevision', 31, 16},
    {'contractRevision', 32, 16},
    {'schemaId', 33, 1024},
    {'fanoutId', 2, 32},
    {'snapshotId', 23, 32},
    {'rootAttempt', 3, 16},
    {'shardTotal', 24, 16},
    {'fanoutIntentDigest', 36, 64},
    {'createDeadlineAt', 18, 16}
}
for _, item in ipairs(exact) do
    if field(root, item[1], item[3]) ~= ARGV[item[2]] then
        return {failure or 'IDENTITY_MISMATCH'}
    end
end
-- 定义允许后来变更或删除，但来源和永久修订、fence历史不能回退成另一份完成证据。
local protocol = number(root, 'protocolVersion', nil)
local codec = field(root, 'wireCodec', 8)
local revision = number(KEYS[7], 'definitionRevision', nil)
local deleted = number(KEYS[7], 'deletedRevision', -1)
local jobState = field(KEYS[7], 'state', 32)
if field(KEYS[7], 'jobName', 128) ~= ARGV[8] or field(KEYS[7], 'schedulerQualifier', 128) ~= ARGV[29]
        or protocol <= 0 or protocol > tonumber(ARGV[30]) or not codec or codec == ''
        or not string.find(',' .. ARGV[34] .. ',', ',' .. codec .. ',', 1, true) then
    return {failure or 'IDENTITY_MISMATCH'}
end
if revision < tonumber(ARGV[31]) or deleted > revision
        or (jobState ~= 'ENABLED' and jobState ~= 'PAUSED' and jobState ~= 'DISABLED'
            and jobState ~= 'CONFLICT' and jobState ~= 'DELETED')
        or number(root, 'attempt', nil) ~= tonumber(ARGV[3]) or number(root, 'leaseUntil', nil) <= 0 then
    return {failure or 'STORAGE_MISMATCH'}
end
local expectedOwner = ARGV[61] == 'FANOUT_CREATING' and ARGV[20] or ''
if field(root, 'owner', 386) ~= expectedOwner or field(root, 'attemptToken', 16) ~= ARGV[21] then
    return {failure or 'STALE_OWNER'}
end
if number(KEYS[8], ARGV[8], nil) < tonumber(ARGV[21]) then
    return {failure or 'FENCING_REGRESSION'}
end
-- 两种原责任移交必须保持各自完整形状，部分等待转换不能借终态字段被解释为完整完成。
local waitingFields = {
    {'fanoutWaitingIntentDigest', 12, 64},
    {'fanoutCommitIntentDigest', 16, 64},
    {'fanoutCommittedAt', 14, 16},
    {'fanoutCompletionId', 15, 41},
    {'waitDeadlineAt', 13, 16}
}
for _, item in ipairs(waitingFields) do
    local value = field(root, item[1], item[3])
    if (ARGV[61] == 'WAITING_CHILDREN' and value ~= ARGV[item[2]])
            or (ARGV[61] == 'FANOUT_CREATING' and value ~= nil) then
        return {failure or 'INTENT_MISMATCH'}
    end
end
-- 普通根的恢复入口必须已经退出，串行槽不能仍由旧根占据；其它合法任务的当前控制保持不变。
for _, index in ipairs({2, 4, 5, 9}) do
    if redis.call('ZSCORE', KEYS[index], ARGV[1]) then
        return {'STORAGE_MISMATCH'}
    end
end
local occupied = field(KEYS[3], ARGV[8], 32)
if occupied and (#occupied ~= 32 or string.find(occupied, '[^0-9a-f]')) then
    return {failure or 'IDENTITY_MISMATCH'}
end
if occupied == ARGV[1] then
    return {'STORAGE_MISMATCH'}
end
local finished, expiry = tonumber(ARGV[52]), tonumber(ARGV[53])
-- 原确认固定完成时刻和事件，换一组自洽的结果或摘要仍不能代替调用方实际取得的完成历史。
local completionFields = {
    {'fanoutRootCancelIntentDigest', 49, 64},
    {'fanoutRootCancelCompletedDigest', 49, 64},
    {'fanoutRootCancelStartedAt', 52, 16},
    {'fanoutRootCancelCompletedAt', 52, 16},
    {'finishedAt', 52, 16},
    {'fanoutRootCancelExpireAt', 53, 16},
    {'fanoutRootCancelEventId', 54, 41},
    {'resultCode', 51, 32},
    {'errorType', 42, 4096},
    {'resultSummary', 44, #ARGV[44]}
}
for _, item in ipairs(completionFields) do
    if field(root, item[1], item[3]) ~= ARGV[item[2]] then
        return {failure or 'INTENT_MISMATCH'}
    end
end
if failure then
    return {failure}
end
local cancelledAt = number(root, 'cancelRequestedAt', 0)
if failure then
    return {failure}
end
if not finished or finished <= 0 or finished > entered or not expiry
        or tonumber(ARGV[46]) > maximum - finished or expiry ~= finished + tonumber(ARGV[46])
        or cancelledAt > entered then
    return {failure or 'CLOCK_MISMATCH'}
end
local entries = redis.call('XRANGE', KEYS[6], ARGV[54], ARGV[54], 'COUNT', 1)
local expectedEvent = {'runId', ARGV[1], 'state', ARGV[50], 'resultCode', ARGV[51], 'fanoutRootCancelIntentDigest', ARGV[49]}
if #entries ~= 1 or entries[1][1] ~= ARGV[54] or #entries[1][2] ~= #expectedEvent then
    return {'STORAGE_MISMATCH'}
end
for index, value in ipairs(expectedEvent) do
    if entries[1][2][index] ~= value then
        return {'STORAGE_MISMATCH'}
    end
end

-- array 业务作用：仅接受完整定长JSON数组，额外对象键、缺项和非顺序材料不能成为原交接见证。
-- 参数说明：
-- - value：有界JSON解码后的候选数组。
-- - size：原协议要求的精确长度。
-- 返回：完整数组时true；其它结构拒绝，不枚举任何Redis目标。
local function array(value, size)
    if type(value) ~= 'table' or #value ~= size then
        return false
    end
    local count = 0
    for key in pairs(value) do
        if type(key) ~= 'number' or key < 1 or key > size or key ~= math.floor(key) then
            return false
        end
        count = count + 1
    end
    return count == size
end

local witness = field(root, 'fanoutRootCancelHandoff', 262144)
local digest = field(root, 'fanoutRootCancelHandoffDigest', 40)
if failure then
    return {failure}
end
if not witness and not digest then
    if ARGV[56] ~= '0' or ARGV[57] ~= '0' or ARGV[58] ~= '' or ARGV[59] ~= '0' or ARGV[60] ~= '-1' then
        return {'STORAGE_MISMATCH'}
    end
else
    if not witness or not digest or #digest ~= 40 or redis.sha1hex(witness) ~= digest then
        return {'STORAGE_MISMATCH'}
    end
    local ok, proof = pcall(cjson.decode, witness)
    local processed = tonumber(ARGV[56])
    if not ok or not array(proof, 5) or proof[1] ~= ARGV[49] or proof[2] ~= ARGV[52]
            or proof[3] ~= ARGV[53] or type(proof[4]) ~= 'boolean'
            or (proof[4] and '1' or '0') ~= ARGV[59] or not processed or processed < 1 or processed > 100
            or not array(proof[5], processed) or ARGV[35] == 'PARALLEL' then
        return {'STORAGE_MISMATCH'}
    end
    local cancelled, opened, previousScore, previousID = 0, '', -1, ''
    local limits = {32, 128, 128, 128, 16, 16, 16, 1024, 8, 16, 16, 386, 16, 16, 32, 16, 16, 32, 64}
    -- 已有完整父根确认只证明当时交接已完成；后继及reaper可合法推进，不在只读复验中重新要求旧业务初态。
    for index, entry in ipairs(proof[5]) do
        if not array(entry, 5) or type(entry[1]) ~= 'string' or #entry[1] ~= 32
                or string.find(entry[1], '[^0-9a-f]') or entry[1] == ARGV[1]
                or type(entry[2]) ~= 'string' or type(entry[5]) ~= 'string' or opened ~= '' then
            return {'STORAGE_MISMATCH'}
        end
        local score = tonumber(entry[2])
        if not score or score < 0 or score > maximum or score ~= math.floor(score)
                or entry[2] ~= string.format('%.0f', score) or score < previousScore
                or score == previousScore and entry[1] <= previousID then
            return {'STORAGE_MISMATCH'}
        end
        previousScore, previousID = score, entry[1]
        if entry[3] == 'MISSING' then
            if not array(entry[4], 0) or entry[5] ~= '' then
                return {'STORAGE_MISMATCH'}
            end
        else
            if not array(entry[4], 19) then
                return {'STORAGE_MISMATCH'}
            end
            for column, value in ipairs(entry[4]) do
                if value ~= false and (type(value) ~= 'string' or #value > limits[column]) then
                    return {'STORAGE_MISMATCH'}
                end
            end
            if entry[4][1] ~= entry[1] or entry[4][2] ~= ARGV[8] or entry[4][3] ~= ARGV[29] then
                return {'STORAGE_MISMATCH'}
            end
            if entry[3] == 'CANCEL' then
                if entry[4][15] ~= 'CANCELLED' or entry[4][17] ~= ARGV[52]
                        or entry[4][18] ~= 'JOB_DELETED' or entry[4][19] ~= ARGV[49] then
                    return {'STORAGE_MISMATCH'}
                end
                local left, right = string.match(entry[5], '^([0-9]+)%-([0-9]+)$')
                for _, part in ipairs({left or '', right or ''}) do
                    if part == '' or #part > 20 or (#part > 1 and string.sub(part, 1, 1) == '0')
                            or (#part == 20 and part > '18446744073709551615') then
                        return {'STORAGE_MISMATCH'}
                    end
                end
                if entry[5] == '0-0' then
                    return {'STORAGE_MISMATCH'}
                end
                cancelled = cancelled + 1
            elseif entry[3] == 'OPEN' then
                if index ~= processed or entry[5] ~= '' or entry[4][15] ~= 'QUEUED'
                        or entry[4][16] ~= ARGV[52] or entry[4][19] ~= ARGV[49] then
                    return {'STORAGE_MISMATCH'}
                end
                opened = entry[1]
            else
                local state = entry[4][15]
                if entry[3] ~= 'REMOVE' or entry[5] ~= '' or (state ~= 'SUCCEEDED' and state ~= 'FAILED'
                        and state ~= 'DEAD' and state ~= 'SKIPPED' and state ~= 'CANCELLED') then
                    return {'STORAGE_MISMATCH'}
                end
            end
        end
    end
    if tostring(cancelled) ~= ARGV[57] or opened ~= ARGV[58] or (opened ~= '' and '0' or '-1') ~= ARGV[60]
            or (proof[4] and (processed ~= 100 or opened ~= '')) then
        return {'STORAGE_MISMATCH'}
    end
end
local now = clock()
local ttl = redis.call('PTTL', root)
if not now or now < entered then
    return {'CLOCK_MISMATCH'}
end
if expiry <= now or ttl <= 0 or ttl > expiry - entered + 1 or ttl < expiry - now - 1 then
    return {'RETENTION_LIMIT'}
end
return {'OK', string.format('%.0f', now), digest or ''}
