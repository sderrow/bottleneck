local state = process_tick(now, false)

return {state['orphaned'], state['refill_in'] or false, state['capacity']}
