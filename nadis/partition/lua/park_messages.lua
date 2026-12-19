
-- KEYS[1]=分区锁完整key KEYS[2]=源stream KEYS[3]=quarantine KEYS[4]=marker KEYS[5]=parked索引
-- ARGV[1]=holder ARGV[2]=group ARGV[3]=park_id ARGV[4]=墙钟ms ARGV[5]=条数 n
-- ARGV[6..6+2n-1] = id1,payload1,id2,payload2,...

local function type_bad(key, want)
    local t = redis.call('TYPE', key)['ok']
    return t ~= 'none' and t ~= want
end
if type_bad(KEYS[1], 'hash')   then return 'PRECHECK_LOCK_TYPE' end
if type_bad(KEYS[2], 'stream') then return 'PRECHECK_STREAM_TYPE' end
if type_bad(KEYS[3], 'hash')   then return 'PRECHECK_QUARANTINE_TYPE' end
if type_bad(KEYS[4], 'hash')   then return 'PRECHECK_MARKER_TYPE' end
if type_bad(KEYS[5], 'string') then return 'PRECHECK_INDEX_TYPE' end

if redis.call('hexists', KEYS[1], ARGV[1]) == 0 then
    return 'NOT_HOLDER'
end

local mstate = redis.call('HGET', KEYS[4], 'state')
local mpark  = redis.call('HGET', KEYS[4], 'park_id')
if mstate == 'Parked' and mpark == ARGV[3] then
    return 1
end
if mstate ~= false and mstate ~= 'Resumed' and mstate ~= 'Dropped' and mstate ~= 'Dlqed' then
    return 'PRECHECK_MARKER_STATE:' .. tostring(mstate)
end

local n = tonumber(ARGV[5])
for i = 0, n - 1 do
    local id = ARGV[6 + i * 2]
    local pend = redis.call('XPENDING', KEYS[2], ARGV[2], id, id, 1)
    if #pend == 0 then
        return 'NOT_IN_PEL:' .. id
    end
end

for i = 0, n - 1 do
    redis.call('HSET', KEYS[3], tostring(i), ARGV[7 + i * 2])
    redis.call('HSET', KEYS[3], 'id:' .. tostring(i), ARGV[6 + i * 2])
end
redis.call('HSET', KEYS[3], 'n', ARGV[5])
for i = 0, n - 1 do
    redis.call('XACK', KEYS[2], ARGV[2], ARGV[6 + i * 2])
end
local next_ver = 1
if mstate == 'Resumed' or mstate == 'Dropped' or mstate == 'Dlqed' then
    local old_ver = tonumber(redis.call('HGET', KEYS[4], 'version') or '0') or 0
    next_ver = old_ver + 1
    redis.call('DEL', KEYS[4])
end
redis.call('HSET', KEYS[4], 'state', 'Parked', 'park_id', ARGV[3], 'n', ARGV[5], 'parked_at', ARGV[4], 'version', next_ver)
redis.call('SET', KEYS[5], ARGV[3])
return 1
