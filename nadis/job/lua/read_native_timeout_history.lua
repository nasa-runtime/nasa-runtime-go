-- 业务作用：有界查看普通完成流，选出带完整普通回填意图的失败事件。原运行与桶保护仍须分别核对。
-- KEYS[1] 为原普通完成流；ARGV 为上次观察位置与本页上限。
-- 返回：下页起点及候选事件、运行和意图。超过本页的记录留在原流中。
local limit = tonumber(ARGV[2])
if not limit or limit < 1 or limit > 16 then
    return {}
end
local rows = redis.call('XRANGE', KEYS[1], ARGV[1], '+', 'COUNT', limit)
local nextCursor = '$'
if #rows == limit then
    nextCursor = '(' .. rows[#rows][1]
end
local result = {nextCursor}
for _, row in ipairs(rows) do
    local cells = row[2]
    if #cells == 8 and cells[1] == 'runId' and #cells[2] == 32 and cells[3] == 'state' and cells[4] == 'FAILED'
            and cells[5] == 'resultCode' and cells[6] == 'FAILED' and cells[7] == 'fanoutOrdinaryFinishIntent'
            and #cells[8] == 64 then
        result[#result + 1] = row[1]
        result[#result + 1] = cells[2]
        result[#result + 1] = cells[8]
    end
end
return result
