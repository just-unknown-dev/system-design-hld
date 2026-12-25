-- Sliding window counter: two counters per key, this window's and the last one's. The last one counts
-- in proportion to how much of it still overlaps the sliding window (it assumes those requests were spread evenly).
-- KEYS[1]  the key's state, a hash: win (this window's number), curr (let through in it), prev (in the one before)
-- ARGV     limit, window_ms, now_ms ("" = Redis's own clock)
-- returns  {allowed (1/0), remaining, retry_after_ms, reset_ms, delay_ms, now_ms}
local limit, window = tonumber(ARGV[1]), tonumber(ARGV[2])
local now = tonumber(ARGV[3])
if not now then local t = redis.call('TIME'); now = t[1] * 1000 + t[2] / 1000 end

local win = math.floor(now / window)
local s = redis.call('HMGET', KEYS[1], 'win', 'curr', 'prev')
local last, curr, prev = tonumber(s[1]), tonumber(s[2]) or 0, tonumber(s[3]) or 0
if last ~= win then                              -- a new window: the old "this window" becomes "the last one"
  if last == win - 1 then prev = curr else prev = 0 end
  curr = 0
end
local into = (now - win * window) / window       -- how far into this window we are, 0 to 1
local estimate = prev * (1 - into) + curr        -- requests in the last `window` ms, estimated
local reset = math.ceil((win + 1) * window - now)

if estimate + 1 > limit then
  local wait                                     -- when the estimate leaves room for one more
  if curr + 1 <= limit then
    wait = (1 - (limit - 1 - curr) / prev) * window - (now - win * window)
  else
    wait = reset + math.max(0, 1 - (limit - 1) / curr) * window
  end
  return {0, 0, math.ceil(wait), reset, 0, now}
end
curr = curr + 1
redis.call('HSET', KEYS[1], 'win', win, 'curr', curr, 'prev', prev)
redis.call('PEXPIRE', KEYS[1], 2 * window)
return {1, math.floor(limit - estimate - 1), 0, reset, 0, now}
