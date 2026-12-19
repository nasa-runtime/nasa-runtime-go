
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 1 then
    return redis.call('HDEL', KEYS[1], ARGV[1])
end
return 0
