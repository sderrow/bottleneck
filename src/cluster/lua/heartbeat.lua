local state = process_tick(now, true)

return {state['orphaned'], state['refill_in']}
