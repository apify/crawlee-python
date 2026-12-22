local in_progress_key = KEYS[1]
local unique_key = ARGV[1]
local client_id = ARGV[2]
local blocked_until_timestamp = tonumber(ARGV[3])

local in_progress_data = redis.call('hget', in_progress_key, unique_key)
if not in_progress_data then
    return 0
end

local data = cjson.decode(in_progress_data)
if data.client_id ~= client_id then
    return 0
end

-- The lock must still have an expiry this client wrote, even one that has passed, so a request that went back to the
-- queue and was fetched again isn't served twice. That includes the new expiry, which a run of this call has written
-- when the client resends the command after a lost reply.
local held = false
for i = 3, #ARGV do
    if data.blocked_until_timestamp == tonumber(ARGV[i]) then
        held = true
        break
    end
end
if not held then
    return 0
end

data.blocked_until_timestamp = blocked_until_timestamp
redis.call('hset', in_progress_key, unique_key, cjson.encode(data))

return 1
