-- retireFanoutInbox 业务作用：撤销已核对物理分片的旧通知，保留仍属于外部消费者的消息正文。
-- 参数说明：
-- - inbox：旧目标的同槽收件流，已核对消息身份与类型。
-- - message：本次已核对的原消息 ID。
-- 返回：空值表示收件已经按组职责撤销；组集合超量或损坏时在首写之前返回固定拒绝。
local function retireFanoutInbox(inbox, message)
    local groups = redis.call('XINFO', 'GROUPS', inbox)
    if #groups > 1024 then
        return 'LIMIT'
    end
    local acknowledge, remove = false, true
    for _, group in ipairs(groups) do
        local name
        for index = 1, #group, 2 do
            if group[index] == 'name' then
                name = group[index + 1]
            end
        end
        if type(name) ~= 'string' then
            return 'STORAGE_MISMATCH'
        end
        if name == 'redis-job-fanout' then
            acknowledge = true
        else
            remove = false
        end
    end
    -- 先退出自有组的旧消息责任；仍可能由外组消费的正文必须留在原 Stream。
    if acknowledge then
        redis.call('XACK', inbox, 'redis-job-fanout', message)
    end
    if remove then
        redis.call('XDEL', inbox, message)
    end
    return nil
end
