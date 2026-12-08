local key = KEYS[1]
local rate = tonumber(ARGV[1])
local period = tonumber(ARGV[2])
local capacity = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])
local saved = redis.call('GET', key)
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local debt, last = 0, now
if saved then
    if #saved > 32 then
        return redis.error_reply('ERR invalid token bucket state')
    end
    local amount, stamp = string.match(saved, '^(%d+):(%d+)$')
    debt, last = tonumber(amount), tonumber(stamp)
    if not debt or debt > capacity or not last then
        return redis.error_reply('ERR invalid token bucket state')
    end
end
local stamp = math.max(last, now)
debt = math.max(0, debt - (stamp - last) * rate)
local remaining = capacity - debt
local clock_wait = stamp - now
if cost > remaining then
    local wait = clock_wait + math.ceil((cost - remaining) / rate)
    return {0, math.floor(remaining / period), wait}
end

debt = debt + cost
local ttl = clock_wait + math.ceil(debt / rate)
local state = string.format('%.0f:%.0f', debt, stamp)
redis.call('SET', key, state, 'PX', string.format('%.0f', ttl))
return {1, math.floor((capacity - debt) / period), 0}
