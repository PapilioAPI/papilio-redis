local key = KEYS[1]
local saved = redis.call('GET', key)
if not saved then
    return 0
end
local record = cmsgpack.unpack(saved)
if type(record) ~= 'table' or #record ~= 3 then
    return redis.error_reply('ERR invalid idempotency state')
end
if record[2] ~= ARGV[1] or record[3] ~= false then
    return 0
end
if ARGV[2] == 'abandon' then
    return redis.call('DEL', key)
end
local completed = cmsgpack.pack({record[1], record[2], ARGV[3]})
redis.call('SET', key, completed, 'PX', ARGV[2])
return 1
