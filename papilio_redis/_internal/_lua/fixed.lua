local key = KEYS[1]
local limit = tonumber(ARGV[1])
local cost = tonumber(ARGV[3])
local saved = redis.call('GET', key)
local count = tonumber(saved or '0')
if not count or count < 0 or count > limit or count ~= math.floor(count) then
    return redis.error_reply('ERR invalid fixed window state')
end
local remaining = limit - count
if cost > remaining then
    local wait = redis.call('PTTL', key)
    if wait < 0 then
        return redis.error_reply('ERR fixed window key has no expiry')
    end
    return {0, remaining, math.max(1, wait)}
end
if saved then
    redis.call('INCRBY', key, ARGV[3])
else
    redis.call('SET', key, ARGV[3], 'PX', ARGV[2])
end
return {1, remaining - cost, 0}
