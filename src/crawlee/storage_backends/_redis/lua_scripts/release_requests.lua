local in_progress_key = KEYS[1]
local queue_key = KEYS[2]

local client_id = ARGV[1]

-- Released requests go before the first queued request, in the order of the arguments
local first = redis.call('zrange', queue_key, 0, 0, 'WITHSCORES')
local score = 0
if first[2] then
    score = tonumber(first[2])
end

for i = #ARGV, 2, -1 do
    local unique_key = ARGV[i]
    local in_progress_entry = redis.call('hget', in_progress_key, unique_key)

    -- A request whose lock expired may be back in the queue or locked by another client
    if in_progress_entry and cjson.decode(in_progress_entry).client_id == client_id then
        -- Redis doesn't roll back a script that fails midway, so the request leaves `in_progress` only once it's queued
        score = score - 1
        redis.call('zadd', queue_key, score, unique_key)
        redis.call('hdel', in_progress_key, unique_key)
    end
end
