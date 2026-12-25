-- Token bucket: a bucket of `limit` tokens, refilled at `limit` per window. Each request takes one token.
-- A full bucket lets a burst of `limit` through at once; after that, the refill rate.
-- KEYS[1]  the key's state, a hash: tokens, ts (when they were counted)
-- ARGV     limit (the bucket's size), window_ms, now_ms ("" = Redis's own clock)
-- returns  {allowed (1/0), remaining, retry_after_ms, reset_ms, delay_ms, now_ms}
local size, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local rate = size / window                                  -- tokens added per ms
local now = tonumber(ARGV[3])
if not now then local t = redis.call('TIME'); now = t[1] * 1000 + t[2] / 1000 end

local s = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens, ts = tonumber(s[1]), tonumber(s[2])
if not tokens then tokens, ts = size, now end               -- a new key starts with a full bucket
tokens = math.min(size, tokens + math.max(0, now - ts) * rate)   -- the refill since we last looked

if tokens < 1 then
  return {0, 0, math.ceil((1 - tokens) / rate), math.ceil((size - tokens) / rate), 0, now}
end
tokens = tokens - 1
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], window)                      -- untouched for a window: full again, so forget it
return {1, math.floor(tokens), 0, math.ceil((size - tokens) / rate), 0, now}
