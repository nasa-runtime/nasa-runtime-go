
if redis.call('hexists', KEYS[2], ARGV[3]) == 0 then return {'NOT_HOLDER', ''} end
if ARGV[4] == '1' then
    if redis.call('HGET', KEYS[3], 'state') ~= 'Ready' then return {'FENCE_NOT_READY', ''} end
    if redis.call('HGET', KEYS[3], 'round') ~= ARGV[5] then return {'ROUND_MISMATCH', ''} end
    if redis.call('HGET', KEYS[3], 'nonce') ~= ARGV[6] then return {'NONCE_MISMATCH', ''} end
    if redis.call('HGET', KEYS[3], 'c:' .. ARGV[7]) ~= ARGV[8] then return {'STALE_STAMP', ''} end
end
local cur = redis.call('HGET', KEYS[1], 'state')
if cur ~= ARGV[1] then return {'CONFLICT', cur or ''} end
local v = redis.call('HINCRBY', KEYS[1], 'version', 1)
redis.call('HSET', KEYS[1], 'state', ARGV[2], 'owner_holder', ARGV[3], 'transition_operation_id', ARGV[9])
return {'OK', tostring(v)}
