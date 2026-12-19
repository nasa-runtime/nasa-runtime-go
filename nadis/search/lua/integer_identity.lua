-- 在读取或修改数组身份前检查物理布局，避免操作普通对象的成员。
local root_type = redis.call('JSON.TYPE', KEYS[1])
if root_type and root_type ~= 'array' then
  return redis.error_reply('ARRAY root must be an array')
end
-- 历史浮点身份可能命中相邻大整数，在同一次脚本内检查全部命中类型。
local function identity_error(path)
  if type(path) ~= 'string' then
    return 'ARRAY identity guard is required'
  end
  if not root_type or path == '' then
    return nil
  end
  local id_types = redis.call('JSON.TYPE', KEYS[1], path)
  if type(id_types) ~= 'table' then
    return 'ARRAY identity types are unavailable'
  end
  for i = 1, #id_types do
    if id_types[i] ~= 'integer' then
      return 'ARRAY large integer identity matches a non-integer value'
    end
  end
  return nil
end
local err = identity_error(ARGV[2])
if err then
  return redis.error_reply(err)
end
if ARGV[3] == 'remove' then
  if not root_type then
    return 0
  end
  return redis.call('JSON.DEL', KEYS[1], ARGV[1])
end
if not root_type then
  return false
end
return redis.call('JSON.GET', KEYS[1], ARGV[1])
