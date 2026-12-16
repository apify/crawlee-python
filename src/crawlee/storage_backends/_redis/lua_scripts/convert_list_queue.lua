local queue_key = KEYS[1]
local converted_key = KEYS[2]

-- Crawlee v1 kept the queue in a list
if redis.call('type', queue_key)['ok'] ~= 'list' then
    return 0
end

local unique_keys = redis.call('lrange', queue_key, 0, -1)
redis.call('del', converted_key)
for i, unique_key in ipairs(unique_keys) do
    redis.call('zadd', converted_key, 'NX', i, unique_key)
end

-- Replaces the list in one step, so a script failing midway leaves the list as it was
redis.call('rename', converted_key, queue_key)

return #unique_keys
