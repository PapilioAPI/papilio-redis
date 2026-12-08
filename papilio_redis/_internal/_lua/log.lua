local key = KEYS[1]
local limit = tonumber(ARGV[1])
local period = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local modulus = 4503599627370496 -- 2^52, greater than the maximum active weight.

local function unpack_entry(member)
    local order, _, total, weight = string.match(member, '^(%d+):(%d+):(%d+):(%d+)$')
    return tonumber(order), tonumber(total), tonumber(weight)
end

local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - period)
local newest = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
local stamp, order, total, used = now, 0, 0, 0
if newest[1] then
    local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
    local last_order, last_total = unpack_entry(newest[1])
    local _, first_total, first_weight = unpack_entry(oldest[1])
    if not last_order or not first_total then
        return redis.error_reply('ERR invalid sliding log state; use a new prefix')
    end
    local base = (first_total - first_weight) % modulus
    total = last_total
    used = (total - base) % modulus
    if cost > limit - used then
        local needed = cost - (limit - used)
        local boundary = tonumber(oldest[2])
        -- Find the first expiry that frees enough weight, not just the first expiry.
        if needed > first_weight then
            local lo, hi = 1, redis.call('ZCARD', key) - 1
            while lo < hi do
                local mid = math.floor((lo + hi) / 2)
                local entry = redis.call('ZRANGE', key, mid, mid)[1]
                local _, cumulative = unpack_entry(entry)
                if (cumulative - base) % modulus < needed then
                    lo = mid + 1
                else
                    hi = mid
                end
            end
            boundary = tonumber(redis.call('ZRANGE', key, lo, lo, 'WITHSCORES')[2])
        end
        return {0, math.max(0, limit - used), boundary + period - now}
    end
    if tonumber(newest[2]) >= now then
        stamp = tonumber(newest[2])
        order = last_order + 1
    end
end
-- Redis breaks score ties lexicographically, so the sequence comes first.
local member = string.format('%016.0f:%.0f:%.0f:%.0f', order, stamp, (total + cost) % modulus, cost)
redis.call('ZADD', key, stamp, member)
if not newest[1] then
    redis.call('PEXPIREAT', key, stamp + period)
else
    redis.call('PEXPIREAT', key, stamp + period, 'GT')
end
return {1, limit - used - cost, 0}
