-- Sliding log: the time of every request let through in the last window, kept in a sorted set.
-- KEYS[1]  the key's log (members: request ids, scores: their times in ms)
-- ARGV     limit, window_ms, now_ms ("" = Redis's own clock), member (this request's id)
-- returns  {allowed (1/0), remaining, retry_after_ms, reset_ms, delay_ms, now_ms}
local limit, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local now = tonumber(ARGV[3])
if not now then local t = redis.call('TIME'); now = t[1] * 1000 + t[2] / 1000 end

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)   -- forget requests older than the window
local count = redis.call('ZCARD', KEYS[1])

if count + 1 > limit then                                    -- full: wait until the oldest one leaves the window
  local oldest = redis.call('ZRANGE', KEYS[1], count - limit, count - limit, 'WITHSCORES')
  local wait = math.ceil(tonumber(oldest[2]) + window - now)
  return {0, 0, wait, wait, 0, now}
end
redis.call('ZADD', KEYS[1], now, ARGV[4])
redis.call('PEXPIRE', KEYS[1], window)
return {1, limit - count - 1, 0, window, 0, now}
