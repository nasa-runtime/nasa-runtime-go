-- 业务作用：在一个原Worker Stream上先接管闲置PEL再读取最多一条新消息，只交付有界普通消息定位字段。
-- KEYS[1]实际Stream；ARGV为group、consumer、idle、cursor、source、Worker、最大协议、字段数、单值及总字节预算。
-- 返回EMPTY、NEW、CLAIMED、POISON或STORAGE_MISMATCH；读取会改变PEL，不确认消息或执行Handler。
local kind = redis.call('TYPE', KEYS[1]).ok
if kind ~= 'none' and kind ~= 'stream' then
    return {'STORAGE_MISMATCH'}
end
-- 建组与已存在组都必须通过后续实际接管操作复验；失败不能借错误正文被解释为已经交付。
redis.pcall('XGROUP', 'CREATE', KEYS[1], ARGV[1], '0', 'MKSTREAM')
local claimed = redis.call('XAUTOCLAIM', KEYS[1], ARGV[1], ARGV[2], ARGV[3], ARGV[4], 'COUNT', 1)
if type(claimed) ~= 'table' or (#claimed ~= 2 and #claimed ~= 3)
        or type(claimed[1]) ~= 'string' or type(claimed[2]) ~= 'table' or #claimed[2] > 1 then
    error('dispatch claim shape rejected')
end
local deleted = 0
if claimed[3] then
    if type(claimed[3]) ~= 'table' or #claimed[3] > 10 then
        error('dispatch removed pending shape rejected')
    end
    deleted = #claimed[3]
end
local cursor = claimed[1]
local origin, entry
if #claimed[2] > 0 then
    -- 普通接管沿共享PEL投递计数语义，同时只返回后续通过元数据预算的这一条记录。
    origin, entry = 'CLAIMED', claimed[2][1]
else
    -- 无BLOCK，调用者显式安排下一轮，控制面和其它业务不承担长期占用借用连接的责任。
    local fresh = redis.call('XREADGROUP', 'GROUP', ARGV[1], ARGV[2], 'COUNT', 1, 'STREAMS', KEYS[1], '>')
    if not fresh or type(fresh) == 'table' and #fresh == 0 then
        return {'EMPTY', cursor, tostring(deleted)}
    end
    if type(fresh) ~= 'table' or #fresh ~= 1 or type(fresh[1]) ~= 'table' or #fresh[1] ~= 2
            or fresh[1][1] ~= KEYS[1] or type(fresh[1][2]) ~= 'table' or #fresh[1][2] > 1 then
        error('dispatch new entry shape rejected')
    end
    -- 精确目标也可携带规范空消息数组；它只证明本轮无新消息，不能借此忽略其它键或畸形行。
    if #fresh[1][2] == 0 then
        return {'EMPTY', cursor, tostring(deleted)}
    end
    origin, entry = 'NEW', fresh[1][2][1]
end
if type(entry) ~= 'table' or #entry ~= 2 or type(entry[1]) ~= 'string' or type(entry[2]) ~= 'table' then
    error('dispatch entry shape rejected')
end
local id, fields = entry[1], entry[2]
-- Stream已有正文会参与服务器读取，返回应用前必须收敛到固定数量及总量的元数据，超限保留PEL待核对。
if #fields == 0 or #fields % 2 ~= 0 or #fields > 2 * tonumber(ARGV[8]) then
    return {'POISON', cursor, tostring(deleted), id, origin, 'metadata'}
end
local seen, values, size = {}, {}, 0
for index = 1, #fields, 2 do
    local name, value = fields[index], fields[index + 1]
    if type(name) ~= 'string' or type(value) ~= 'string'
            or #name == 0 or #name > 64 or #value > tonumber(ARGV[9]) or seen[name] then
        return {'POISON', cursor, tostring(deleted), id, origin, 'metadata'}
    end
    size = size + #name + #value
    if size > tonumber(ARGV[10]) then
        return {'POISON', cursor, tostring(deleted), id, origin, 'metadata'}
    end
    seen[name], values[name] = true, value
end
local job, run, source = values['jobName'], values['runId'], values['schedulerQualifier']
if not job or #job == 0 or #job > 128 or not string.match(job, '^[A-Za-z0-9][A-Za-z0-9._:%-]*$')
        or not run or #run ~= 32 or string.find(run, '[^0-9a-f]') or source ~= ARGV[5]
        or values['workerName'] and values['workerName'] ~= ARGV[6] then
    return {'POISON', cursor, tostring(deleted), id, origin, 'metadata'}
end
local protocol = values['protocolVersion']
if protocol and (#protocol > 16 or not string.match(protocol, '^[1-9][0-9]*$')
        or tonumber(protocol) > tonumber(ARGV[7])) then
    return {'POISON', cursor, tostring(deleted), id, origin, 'metadata'}
end
return {origin, cursor, tostring(deleted), id, job, run, source}
