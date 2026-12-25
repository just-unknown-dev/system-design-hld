-- Leaky bucket (as a queue): requests wait in a bucket of `limit` places that leaks one request every
-- window / limit ms. A full bucket turns new requests away; the ones inside leave at a steady pace.
-- KEYS[1]  the key's state, a hash: level (requests in the bucket), ts (when it was measured)
-- ARGV     limit (the bucket's size), window_ms, now_ms ("" = Redis's own clock)
-- returns  {allowed (1/0), remaining, retry_after_ms, reset_ms, delay_ms (how long this one waits), now_ms}
local size, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local rate = size / window                                  -- requests leaked per ms
local now = tonumber(ARGV[3])
if not now then local t = redis.call('TIME'); now = t[1] * 1000 + t[2] / 1000 end

local s = redis.call('HMGET', KEYS[1], 'level', 'ts')
local level, ts = tonumber(s[1]) or 0, tonumber(s[2]) or now
level = math.max(0, level - math.max(0, now - ts) * rate)   -- what leaked out since we last looked

if level + 1 > size then
  return {0, 0, math.ceil((level + 1 - size) / rate), math.ceil(level / rate), 0, now}
end
level = level + 1
redis.call('HSET', KEYS[1], 'level', level, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(level / rate) + 1) -- empty by then, so forget it
return {1, math.floor(size - level), 0, math.ceil(level / rate), math.ceil((level - 1) / rate), now}
