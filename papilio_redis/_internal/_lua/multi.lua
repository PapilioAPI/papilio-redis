local key = KEYS[1]
local cost = tonumber(ARGV[1])
local saved = redis.call('GET', key)
local state = {}
if saved then
    if #saved > 512 then
        return redis.error_reply('ERR invalid multi limit state')
    end
    state = cmsgpack.unpack(saved)
    if type(state) ~= 'table' or #state ~= #ARGV - 1 then
        return redis.error_reply('ERR invalid multi limit state')
    end
end
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local latest, wait = 0, 0
local remaining = {}
for i = 2, #ARGV, 2 do
    local limit = tonumber(ARGV[i])
    local period = tonumber(ARGV[i + 1])
    local count, deadline = state[i - 1] or 0, state[i] or 0
    if deadline <= now then
        count, deadline = 0, now + period
    end
    local left = limit - count
    remaining[#remaining + 1] = left
    if cost > left then
        wait = math.max(wait, deadline - now)
    end
    state[i - 1], state[i] = count + cost, deadline
    latest = math.max(latest, deadline)
end
if wait == 0 then
    redis.call('SET', key, cmsgpack.pack(state), 'PXAT', latest)
    for i = 1, #remaining do
        remaining[i] = remaining[i] - cost
    end
end
table.insert(remaining, 1, wait)
return remaining
