local key = KEYS[1]
local interval = tonumber(ARGV[1])
local max_delay = tonumber(ARGV[2])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local saved = redis.call('GET', key)
local next_start = tonumber(saved or '0')
if not next_start then
    return redis.error_reply('ERR invalid pacer state')
end
local start = math.max(now, next_start)
local delay = start - now
if delay > max_delay then
    return {0, delay - max_delay}
end
local next = string.format('%.0f', start + interval)
redis.call('SET', key, next, 'PXAT', next)
return {1, delay}
