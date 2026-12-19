
if redis.call('HGET', KEYS[1], 'state') == ARGV[1] then
    redis.call('HSET', KEYS[1], 'transition_operation_id', ARGV[2])
    return 1
end
return 0
