local running = ARGV[num_static_argv + 1] == '1'
local queued_weight = tonumber(ARGV[num_static_argv + 2])

local state = process_tick(now, false)
local capacity = state['capacity']
local reservoir = state['reservoir']

-- Keep the keys alive for running and queued jobs. The exception is a queue blocked
-- only by orphaned jobs: letting the keys expire is what frees those slots. A
-- reservoir shortfall never counts, since expiring would hand out fresh quota.
local blocked_by_orphans = not running and capacity ~= nil and queued_weight ~= nil
  and queued_weight > capacity
  and queued_weight <= capacity + state['orphaned']
  and (reservoir == nil or queued_weight <= reservoir)

if (running or queued_weight ~= nil) and not blocked_by_orphans then
  refresh_expiration(0, 0, tonumber(redis.call('hget', settings_key, 'groupTimeout')))
end

return {state['orphaned'], state['refill_in'] or false, capacity}
