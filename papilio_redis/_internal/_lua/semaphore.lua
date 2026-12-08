local key = KEYS[1]
local limit = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', key, '-inf', now)
local used = redis.call('ZCARD', key)
if used >= limit then
    return 0
end
local deadline = now + ttl
redis.call('ZADD', key, deadline, ARGV[3])
if used == 0 then
    redis.call('PEXPIREAT', key, deadline)
else
    redis.call('PEXPIREAT', key, deadline, 'GT')
end
return 1
