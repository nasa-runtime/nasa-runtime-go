-- 读取原布局的同槽键来核对实际策略，固定回执与布局内容及存续无关。
local kind = redis.call('TYPE', ARGV[1])
if kind then
    return 1
end
return 0
