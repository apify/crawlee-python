local items_key = KEYS[1]
local metadata_key = KEYS[2]
local timestamp = ARGV[1]
local item_count = #ARGV - 1

local item_counts = redis.call('JSON.GET', metadata_key, '$.item_count')
-- The dataset was dropped.
if not item_counts then
    return redis.error_reply('ERR the dataset does not exist')
end

-- The items get the numbers after the last pushed item.
local first_number = cjson.decode(item_counts)[1] + 1
local fields_and_values = {}
for index = 1, item_count do
    fields_and_values[#fields_and_values + 1] = first_number + index - 1
    fields_and_values[#fields_and_values + 1] = ARGV[index + 1]
end
redis.call('HSET', items_key, unpack(fields_and_values))

-- Counted after the items are stored, so that a failed `HSET` leaves the count unchanged.
redis.call('JSON.NUMINCRBY', metadata_key, '$.item_count', item_count)
redis.call('JSON.SET', metadata_key, '$.accessed_at', timestamp, 'XX')
redis.call('JSON.SET', metadata_key, '$.modified_at', timestamp, 'XX')
