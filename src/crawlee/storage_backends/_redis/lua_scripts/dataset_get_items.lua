local items_key = KEYS[1]
local metadata_key = KEYS[2]
local offset = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])
local desc = ARGV[3] == '1'
local accessed_at = ARGV[4]

local item_counts = redis.call('JSON.GET', metadata_key, '$.item_count')
-- The dataset was dropped.
if not item_counts then
    return false
end

local total = cjson.decode(item_counts)[1]
local remaining = math.max(total - offset, 0)
if limit < 0 or limit > remaining then
    limit = remaining
end

-- The items are numbered from 1 in push order, and with `desc` the positions count from the last one.
local first_number = offset + 1
local step = 1
if desc then
    first_number = total - offset
    step = -1
end

-- The items are read in batches, since Lua in Redis fails to unpack about 8000 values.
local result = {total}
local numbers = {}
for position = 0, limit - 1 do
    numbers[#numbers + 1] = first_number + position * step
    if #numbers == 1000 or position == limit - 1 then
        local values = redis.call('HMGET', items_key, unpack(numbers))
        for index = 1, #numbers do
            -- A missing item is returned as JSON `null`, so that the items of the page join into one JSON array.
            result[#result + 1] = values[index] or 'null'
        end
        numbers = {}
    end
end

-- An empty timestamp means that the access isn't due to be written.
if accessed_at ~= '' then
    redis.call('JSON.SET', metadata_key, '$.accessed_at', accessed_at, 'XX')
end

return result
