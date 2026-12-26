local queue_key = KEYS[1]
local in_progress_key = KEYS[2]
local data_key = KEYS[3]
local client_id = ARGV[1]
local blocked_until_timestamp = ARGV[2]
local batch_size = tonumber(ARGV[3])

-- Read a batch of unique keys from the queue
local unique_keys = redis.call('ZRANGE', queue_key, 0, batch_size - 1)
if #unique_keys == 0 then
    return nil
end

-- Get requests data
local requests_data = redis.call('HMGET', data_key, unpack(unique_keys))

-- Prepare results and update in_progress
local final_result = {}
local in_progress_hmset = {}
local in_progress_data = cjson.encode({
    client_id = client_id,
    blocked_until_timestamp = tonumber(blocked_until_timestamp)
})
for i = 1, #unique_keys do
    local unique_key = unique_keys[i]
    local request_data = requests_data[i]

    if request_data then
        -- Add to in_progress hash
        table.insert(in_progress_hmset, unique_key)
        table.insert(in_progress_hmset, in_progress_data)

        table.insert(final_result, unique_key)
        table.insert(final_result, request_data)
    end
end

-- Update in_progress hash
if #in_progress_hmset > 0 then
    redis.call('HMSET', in_progress_key, unpack(in_progress_hmset))
end

-- Redis doesn't roll back a script that fails midway, so the requests leave the queue only after `in_progress` is
-- written. A queued request without data leaves the queue without being served.
redis.call('ZREM', queue_key, unpack(unique_keys))

-- Return the unique key and the data of each request, one after the other
return final_result
