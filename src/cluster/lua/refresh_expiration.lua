local refresh_expiration = function (now, nextRequest, groupTimeout)

  if groupTimeout ~= nil then
    -- A client rejoining after idling must not shorten a longer minTime reservation
    local ttl = math.max((nextRequest + groupTimeout) - now, redis.call('pttl', settings_key))

    for i = 1, #KEYS do
      redis.call('pexpire', KEYS[i], ttl)
    end
  end

end
