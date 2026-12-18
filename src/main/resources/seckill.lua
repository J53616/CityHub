-- KEYS: stock, buyers, campaign window, reservation owners, pending orders
-- ARGV: voucher ID, user ID, order ID (keep IDs as strings to preserve all 64 bits)
local stock = tonumber(redis.call('GET', KEYS[1]))
if not stock then return -1 end
local window = redis.call('HMGET', KEYS[3], 'begin', 'end')
if not window[1] or not window[2] then return -2 end
local clock = redis.call('TIME')
local now = clock[1] * 1000 + math.floor(clock[2] / 1000)
if now < tonumber(window[1]) then return 3 end
if now >= tonumber(window[2]) then return 4 end
if stock <= 0 then return 1 end
if redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then return 2 end

local event = ARGV[3] .. ':' .. ARGV[1] .. ':' .. ARGV[2]
redis.call('ZADD', KEYS[5], now + 10000, event)
redis.call('HSET', KEYS[4], ARGV[2], ARGV[3])
redis.call('SADD', KEYS[2], ARGV[2])
redis.call('DECR', KEYS[1])
return 0
