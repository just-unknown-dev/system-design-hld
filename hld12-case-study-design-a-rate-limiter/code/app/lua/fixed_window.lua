-- Fixed window: one counter per key, for the current window (a clock minute when the window is 60 s).
-- KEYS[1]  the key's state, a hash: win (which window), count (requests let through in it)
-- ARGV     limit, window_ms, now_ms ("" = Redis's own clock)
-- returns  {allowed (1/0), remaining, retry_after_ms, reset_ms, delay_ms, now_ms}
local limit, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local now = tonumber(ARGV[3])
if not now then local t = redis.call('TIME'); now = t[1] * 1000 + t[2] / 1000 end

local win = math.floor(now / window)
local s = redis.call('HMGET', KEYS[1], 'win', 'count')
local count = 0
if tonumber(s[1]) == win then count = tonumber(s[2]) end   -- a new window starts at zero
local reset = math.ceil((win + 1) * window - now)          -- ms until this window ends

if count + 1 > limit then
  return {0, 0, reset, reset, 0, now}                       -- full: come back when the window ends
end
count = count + 1
redis.call('HSET', KEYS[1], 'win', win, 'count', count)
redis.call('PEXPIRE', KEYS[1], reset)
return {1, limit - count, 0, reset, 0, now}
