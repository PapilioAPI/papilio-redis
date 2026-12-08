local key = KEYS[1]
local limit = tonumber(ARGV[1])
local period = tonumber(ARGV[2])
local cost = tonumber(ARGV[3]) * period
local saved = redis.call('GET', key)
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local window = math.floor(now / period)
local current, previous = 0, 0
if saved then
    if #saved > 49 then
        return redis.error_reply('ERR invalid sliding counter state')
    end
    local index, curr, prev = string.match(saved, '^(%d+):(%d+):(%d+)$')
    index, curr, prev = tonumber(index), tonumber(curr), tonumber(prev)
    if not index or not curr or not prev or curr > limit or prev > limit then
        return redis.error_reply('ERR invalid sliding counter state')
    end
    if index >= window then
        window, current, previous = index, curr, prev
    elseif index == window - 1 then
        previous = curr
    end
end
local start = window * period
local clock_wait = math.max(0, start - now)
local tail = period - math.max(0, now - start)
local headroom = limit * period - current * period - previous * tail
if cost > headroom then
    local deficit = cost - headroom
    local wait
    if previous > 0 and deficit <= previous * tail then
        wait = math.ceil(deficit / previous)
    else
        -- At the boundary the current count becomes the previous count.
        wait = tail + math.ceil((deficit - previous * tail) / current)
    end
    return {0, math.max(0, math.floor(headroom / period)), clock_wait + wait}
end
local next = current + cost / period
local state = string.format('%.0f:%.0f:%.0f', window, next, previous)
local ttl = clock_wait + tail + period
redis.call('SET', key, state, 'PX', string.format('%.0f', ttl))
return {1, math.floor((headroom - cost) / period), 0}
