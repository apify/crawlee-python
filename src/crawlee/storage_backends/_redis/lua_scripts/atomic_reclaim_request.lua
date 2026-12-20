local in_progress_key = KEYS[1]
local queue_key = KEYS[2]
local data_key = KEYS[3]
local metadata_key = KEYS[4]

local unique_key = ARGV[1]
local request_data = ARGV[2]
local now = ARGV[3]
local forefront = ARGV[4] == '1'
local client_id = ARGV[5]
local blocked_until_timestamp = tonumber(ARGV[6])

-- A request no longer in progress may already be back in the queue, put there by an earlier attempt whose reply was
-- lost or by a stale reclaim. A request that another client fetched after this client's lock expired is left to it.
local in_progress_entry = redis.call('hget', in_progress_key, unique_key)
if not in_progress_entry or cjson.decode(in_progress_entry).client_id ~= client_id then
    return 0
end

redis.call('hset', data_key, unique_key, request_data)
redis.call('json.set', metadata_key, '$.accessed_at', now, 'XX')
redis.call('json.set', metadata_key, '$.modified_at', now, 'XX')

if forefront then
    -- The client serves a forefront request from its local cache, so the request stays blocked for other clients
    local in_progress_data = cjson.encode({
        client_id = client_id,
        blocked_until_timestamp = blocked_until_timestamp
    })
    redis.call('hset', in_progress_key, unique_key, in_progress_data)
else
    -- The request goes after the last queued request
    local last = redis.call('zrange', queue_key, -1, -1, 'WITHSCORES')
    local score = 1
    if last[2] then
        score = tonumber(last[2]) + 1
    end

    -- Redis doesn't roll back a script that fails midway, so the request leaves `in_progress` only once it's queued
    redis.call('zadd', queue_key, score, unique_key)
    redis.call('hdel', in_progress_key, unique_key)
end

return 1
