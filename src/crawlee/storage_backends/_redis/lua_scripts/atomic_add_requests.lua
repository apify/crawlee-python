local queue_key = KEYS[1]
local data_key = KEYS[2]
local metadata_key = KEYS[3]
local added_key = KEYS[4]
local handled_key = KEYS[5]

local forefront = ARGV[1] == '1'
local dedup_strategy = ARGV[2]

-- The status of each request, in the order of the arguments
local STATUS_ADDED = 0
local STATUS_PRESENT = 1
local STATUS_HANDLED = 2

local function contains(key, unique_key)
    if dedup_strategy == 'bloom' then
        return redis.call('bf.exists', key, unique_key) == 1
    end
    return redis.call('sismember', key, unique_key) == 1
end

-- A forefront add counts down from the first queued request, a regular add counts up from the last one
local score_step = 1
local edge = redis.call('zrange', queue_key, -1, -1, 'WITHSCORES')
if forefront then
    score_step = -1
    edge = redis.call('zrange', queue_key, 0, 0, 'WITHSCORES')
end
local score = 0
if edge[2] then
    score = tonumber(edge[2])
end

local statuses = {}
local data_args = {}
local queue_args = {}
local moved_args = {}
local added_keys = {}

for i = 3, #ARGV, 2 do
    local unique_key = ARGV[i]

    -- The added Bloom filter keeps handled requests too, so the handled check goes first
    if contains(handled_key, unique_key) then
        table.insert(statuses, STATUS_HANDLED)
    elseif contains(added_key, unique_key) then
        -- A forefront add moves a request that's still queued to the front, and leaves one in progress alone
        if forefront then
            score = score + score_step
            table.insert(moved_args, score)
            table.insert(moved_args, unique_key)
        end
        table.insert(statuses, STATUS_PRESENT)
    elseif ARGV[i + 1] == '' then
        -- Sent without data because it was added at the check, and a purge removed it since
        table.insert(statuses, STATUS_PRESENT)
    else
        score = score + score_step
        table.insert(queue_args, score)
        table.insert(queue_args, unique_key)
        table.insert(data_args, unique_key)
        table.insert(data_args, ARGV[i + 1])
        table.insert(added_keys, unique_key)
        table.insert(statuses, STATUS_ADDED)
    end
end

if #moved_args > 0 then
    redis.call('zadd', queue_key, 'XX', unpack(moved_args))
end

if #added_keys > 0 then
    redis.call('hset', data_key, unpack(data_args))
    redis.call('zadd', queue_key, unpack(queue_args))

    -- Counted in the same script, so a lost reply doesn't leave the queued requests uncounted
    redis.call('json.numincrby', metadata_key, '$.pending_request_count', #added_keys)
    redis.call('json.numincrby', metadata_key, '$.total_request_count', #added_keys)

    -- Redis doesn't roll back a script that fails midway, so a request counts as added only once it's queued
    if dedup_strategy == 'bloom' then
        redis.call('bf.madd', added_key, unpack(added_keys))
    else
        redis.call('sadd', added_key, unpack(added_keys))
    end
end

return statuses
