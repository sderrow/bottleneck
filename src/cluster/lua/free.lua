local index = ARGV[num_static_argv + 1]
local cancellation = ARGV[num_static_argv + 2]

-- Only enqueue the job for expiry-processing if it still exists in job_weights_key.
-- process_tick may have already expired the job (via its timestamp) before free.lua
-- runs, in which case job_weights_key was already cleared.  Re-adding the job to
-- job_expirations_key with score 0 in that case causes process_tick to decrement
-- client_running a second time, leaving it at -1 and permanently blocking cleanup.
local weight = tonumber(redis.call('hget', job_weights_key, index))
if weight then
  redis.call('zadd', job_expirations_key, 0, index)
  if cancellation == 'retry' then
    -- The job is still queued on its client
    redis.call('hincrby', client_num_queued_key, client, 1)
  end
end

-- A cancelled registration gives its slot back without completing a job
return process_tick(now, false, cancellation ~= '' and weight or nil)['running']
