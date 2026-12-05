"""
The rate limit per write key: a TOKEN BUCKET in Redis (Phase 2).

    bucket of a key:  holds at most 10,000 tokens (the BURST)
                      refills at 2,000 tokens per second (the RATE)
    a batch of N events takes N tokens; not enough tokens -> 429 + Retry-After

Why a bucket and not "N requests per minute" (the login limiter,
app/core/rate_limit.py)?
  - it counts EVENTS, not requests: 1 request of 100 events costs 100
    times more than 1 request of 1 event, so it costs 100 tokens;
  - it allows BURSTS: a phone back online after a week sends its backlog
    at once, and that's fine. A fixed window would refuse it, or (at the
    window's edge) allow twice the limit.
  - it SMOOTHS: after the burst, a key gets the steady rate, no more.

WHY IN REDIS, AND WHY A LUA SCRIPT
Every API process must see the SAME bucket, so it can't live in one
process's memory. And "read tokens, compute, write tokens" must be ATOMIC:
two processes reading 50 tokens at once would both take 40. Redis runs a
Lua script as one step, with nothing in between: no lock, no transaction,
one round trip.

THE TIME comes from OUR clock (an argument of the script), not from Redis:
the tests pin it (FrozenClock), and "wait 0.5 s" is a change of a number.

FAIL OPEN: if Redis can't be reached, the request is allowed and a warning
is logged. Refusing every SDK because the limiter is down would turn a
Redis problem into a full outage.

Android analogy: the same algorithm as Guava's RateLimiter, shared by
every server through Redis.
"""

import logging
import math
from dataclasses import dataclass

from redis.exceptions import RedisError

from app.core import clock
from app.core.redis_client import get_redis

logger = logging.getLogger(__name__)

# KEYS[1] = the bucket.  ARGV = rate per second, burst, now (seconds), cost.
# Returns {1, "0"} when allowed, {0, "<seconds to wait>"} when not.
# (Lua numbers returned to Redis are cut to integers, so the wait is text.)
TOKEN_BUCKET_LUA = """
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local cost = tonumber(ARGV[4])

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil then
  tokens = burst            -- a new key starts with a full bucket
  ts = now
end
if now > ts then            -- refill for the time since the last request
  tokens = math.min(burst, tokens + (now - ts) * rate)
  ts = now
end

local allowed = 0
local wait = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  wait = (cost - tokens) / rate
end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', ts)
-- An idle key's bucket is full again after burst / rate seconds: then it can go.
redis.call('EXPIRE', KEYS[1], math.ceil(burst / rate) + 60)
return {allowed, tostring(wait)}
"""


@dataclass(frozen=True)
class BucketDecision:
    allowed: bool
    retry_after_seconds: int  # 0 when allowed


async def take_tokens(bucket: str, cost: int, rate: float, burst: int) -> BucketDecision:
    """Take `cost` tokens from `bucket`. Never raises: Redis trouble = allowed."""
    # A request can never need more than the bucket holds (it would wait forever).
    cost = max(1, min(cost, burst))
    now = clock.utc_now().timestamp()
    try:
        redis = get_redis()
        allowed, wait = await redis.eval(TOKEN_BUCKET_LUA, 1, f"tl:bucket:{bucket}", rate, burst, now, cost)
    except (RedisError, OSError) as error:
        logger.warning("Rate limiter unavailable (%s); the request is allowed", type(error).__name__)
        return BucketDecision(allowed=True, retry_after_seconds=0)
    if int(allowed) == 1:
        return BucketDecision(allowed=True, retry_after_seconds=0)
    # Round UP: "retry after 0.2 s" said as 0 would invite an instant retry.
    return BucketDecision(allowed=False, retry_after_seconds=max(1, math.ceil(float(wait))))
