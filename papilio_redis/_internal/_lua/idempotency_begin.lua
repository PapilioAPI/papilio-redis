local key = KEYS[1]
local fingerprint = ARGV[1]
local saved = redis.call('GET', key)
if not saved then
    local lease = cmsgpack.pack({fingerprint, ARGV[2], false})
    redis.call('SET', key, lease, 'PX', ARGV[3])
    return {1}
end
local record = cmsgpack.unpack(saved)
if type(record) ~= 'table' or #record ~= 3 then
    return redis.error_reply('ERR invalid idempotency state')
end
if record[1] ~= fingerprint then
    return {0}
end
if record[3] ~= false then
    return {3, record[3]}
end
local ttl = redis.call('PTTL', key)
if ttl < 0 then
    return redis.error_reply('ERR idempotency lease has no expiry')
end
return {2, math.max(1, ttl)}
