package queue

import "github.com/redis/go-redis/v9"

// Every state transition is a single Lua script so it is atomic: a job is
// never in two structures at once, nor in none.
//
// Key layout (P = Options.Prefix, Q = queue name):
//
//	P:job:{id}             hash   job fields + lease_id while active
//	P:queue:Q:pending      list   ready job IDs; LPUSH = tail, RPOP = head (FIFO)
//	P:queue:Q:active       zset   leased job IDs, score = lease deadline (ms)
//	P:queue:Q:scheduled    zset   delayed + retrying job IDs, score = run-at (ms)
//	P:queue:Q:dead         zset   dead-lettered job IDs, score = time of death (ms)
//	P:queues               set    names of every queue ever used
//
// The "processing list" of the classic BRPOPLPUSH pattern is the active
// zset: scoring by lease deadline lets the reaper find expired leases in
// O(log N) instead of scanning a list, and Ack is an O(log N) ZREM instead of
// an O(N) LREM.
//
// Scripts that derive job keys from IDs touch keys not declared in KEYS.
// That is fine on standalone Redis and Sentinel, but not Redis Cluster.

// enqueueScript stores a new job and puts it on the pending list or the
// scheduled zset.
//
//	KEYS[1] job hash   KEYS[2] pending list | scheduled zset   KEYS[3] queues set
//	ARGV[1] id  ARGV[2] queue  ARGV[3] "pending"|"scheduled"  ARGV[4] run-at ms
//	ARGV[5..] hash field/value pairs
//
// Returns 1, or 0 if the ID already exists.
var enqueueScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then return 0 end
redis.call('HSET', KEYS[1], unpack(ARGV, 5))
if ARGV[3] == 'scheduled' then
  redis.call('ZADD', KEYS[2], ARGV[4], ARGV[1])
else
  redis.call('LPUSH', KEYS[2], ARGV[1])
end
redis.call('SADD', KEYS[3], ARGV[2])
return 1
`)

// dequeueScript leases the oldest pending job from the first non-empty queue.
//
//	KEYS    (pending, active) pairs, in priority order
//	ARGV[1] job key prefix  ARGV[2] lease deadline ms  ARGV[3] lease id  ARGV[4] now
//
// Returns the job hash as a flat field/value array, or nil.
var dequeueScript = redis.NewScript(`
for i = 1, #KEYS, 2 do
  while true do
    local id = redis.call('RPOP', KEYS[i])
    if not id then break end
    local jk = ARGV[1] .. id
    if redis.call('EXISTS', jk) == 1 then
      redis.call('ZADD', KEYS[i + 1], ARGV[2], id)
      redis.call('HSET', jk, 'status', 'active', 'lease_id', ARGV[3], 'updated_at', ARGV[4])
      return redis.call('HGETALL', jk)
    end
    -- dangling ID (hash deleted out from under us): drop it and keep looking
  end
end
return false
`)

// ackScript completes a leased job.
//
//	KEYS[1] job hash  KEYS[2] active zset
//	ARGV[1] id  ARGV[2] lease id  ARGV[3] now  ARGV[4] retention seconds (0 keep, <0 delete)
//
// Returns 1, or 0 if the lease is no longer held.
var ackScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'lease_id') ~= ARGV[2] then return 0 end
redis.call('ZREM', KEYS[2], ARGV[1])
local ttl = tonumber(ARGV[4])
if ttl < 0 then
  redis.call('DEL', KEYS[1])
  return 1
end
redis.call('HDEL', KEYS[1], 'lease_id')
redis.call('HSET', KEYS[1], 'status', 'completed', 'updated_at', ARGV[3])
if ttl > 0 then redis.call('EXPIRE', KEYS[1], ttl) end
return 1
`)

// failScript records a failed attempt (Nack) or dead-letters (MoveToDLQ).
//
// Retry vs. DLQ is decided here, inside Redis, from the stored counters:
// a concurrent RetryDead or reaper can never make the decision stale.
//
//	retry_count < max_retries  → retry_count++, status=retrying,
//	                             ZADD scheduled <retry-at ms> id
//	otherwise (or forced)      → status=dead, failed_at=now, last_error kept,
//	                             ZADD dead <now ms> id
//
//	KEYS[1] job hash  KEYS[2] active  KEYS[3] scheduled  KEYS[4] dead
//	ARGV[1] id  ARGV[2] lease id  ARGV[3] error  ARGV[4] now  ARGV[5] now ms
//	ARGV[6] retry-at ms  ARGV[7] retry-at  ARGV[8] "1" to force dead-lettering
//
// Returns {outcome, retry_count}: outcome 0 = lease lost, 1 = retrying, 2 = dead.
var failScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'lease_id') ~= ARGV[2] then return {0, 0} end
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[1], 'lease_id')
local rc  = tonumber(redis.call('HGET', KEYS[1], 'retry_count') or '0')
local max = tonumber(redis.call('HGET', KEYS[1], 'max_retries') or '0')
if ARGV[8] ~= '1' and rc < max then
  rc = redis.call('HINCRBY', KEYS[1], 'retry_count', 1)
  redis.call('HSET', KEYS[1], 'status', 'retrying', 'last_error', ARGV[3],
             'updated_at', ARGV[4], 'scheduled_at', ARGV[7])
  redis.call('ZADD', KEYS[3], ARGV[6], ARGV[1])
  return {1, rc}
end
redis.call('HSET', KEYS[1], 'status', 'dead', 'last_error', ARGV[3],
           'updated_at', ARGV[4], 'failed_at', ARGV[4])
redis.call('ZADD', KEYS[4], ARGV[5], ARGV[1])
return {2, rc}
`)

// requeueScript releases a lease and puts the job back at the head of its
// queue without counting an attempt.
//
//	KEYS[1] job hash  KEYS[2] active  KEYS[3] pending
//	ARGV[1] id  ARGV[2] lease id  ARGV[3] now
var requeueScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'lease_id') ~= ARGV[2] then return 0 end
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[1], 'lease_id')
redis.call('HSET', KEYS[1], 'status', 'pending', 'updated_at', ARGV[3])
redis.call('RPUSH', KEYS[3], ARGV[1])
return 1
`)

// extendScript pushes back a lease deadline.
//
//	KEYS[1] job hash  KEYS[2] active   ARGV[1] id  ARGV[2] lease id  ARGV[3] deadline ms
var extendScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], 'lease_id') ~= ARGV[2] then return 0 end
if not redis.call('ZSCORE', KEYS[2], ARGV[1]) then return 0 end
redis.call('ZADD', KEYS[2], 'XX', ARGV[3], ARGV[1])
return 1
`)

// promoteScript moves due scheduled/retrying jobs onto the pending list.
// It serves both delayed jobs (EnqueueAt/EnqueueIn) and retry backoffs: both
// live in the same per-queue zset, scored by run-at Unix milliseconds.
// ZRANGEBYSCORE + ZREM + LPUSH run as one script, so with several pollers
// running (one per worker process) each due job is promoted exactly once.
//
//	KEYS[1] scheduled  KEYS[2] pending
//	ARGV[1] now ms  ARGV[2] limit  ARGV[3] job key prefix  ARGV[4] now
var promoteScript = redis.NewScript(`
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local jk = ARGV[3] .. id
  if redis.call('EXISTS', jk) == 1 then
    redis.call('HSET', jk, 'status', 'pending', 'updated_at', ARGV[4])
    redis.call('LPUSH', KEYS[2], id)
  end
end
return #ids
`)

// reapScript recovers jobs whose lease expired (worker crashed or hung).
// An expired lease counts as a failed attempt so a job that reliably kills
// its worker (a "poison pill") ends up dead instead of looping forever.
// Recovered jobs go to the head of the queue: they have waited longest.
//
//	KEYS[1] active  KEYS[2] pending  KEYS[3] dead
//	ARGV[1] now ms  ARGV[2] limit  ARGV[3] job key prefix  ARGV[4] now  ARGV[5] error
var reapScript = redis.NewScript(`
local ids = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, ARGV[2])
for _, id in ipairs(ids) do
  redis.call('ZREM', KEYS[1], id)
  local jk = ARGV[3] .. id
  if redis.call('EXISTS', jk) == 1 then
    redis.call('HDEL', jk, 'lease_id')
    local rc  = tonumber(redis.call('HGET', jk, 'retry_count') or '0')
    local max = tonumber(redis.call('HGET', jk, 'max_retries') or '0')
    if rc < max then
      redis.call('HINCRBY', jk, 'retry_count', 1)
      redis.call('HSET', jk, 'status', 'pending', 'last_error', ARGV[5], 'updated_at', ARGV[4])
      redis.call('RPUSH', KEYS[2], id)
    else
      redis.call('HSET', jk, 'status', 'dead', 'last_error', ARGV[5],
                 'updated_at', ARGV[4], 'failed_at', ARGV[4])
      redis.call('ZADD', KEYS[3], ARGV[1], id)
    end
  end
end
return #ids
`)

// retryDeadScript resurrects a dead job with a fresh retry budget.
//
//	KEYS[1] job hash  KEYS[2] dead  KEYS[3] pending   ARGV[1] id  ARGV[2] now
var retryDeadScript = redis.NewScript(`
if redis.call('ZREM', KEYS[2], ARGV[1]) == 0 then return 0 end
redis.call('HSET', KEYS[1], 'status', 'pending', 'retry_count', 0, 'updated_at', ARGV[2])
redis.call('HDEL', KEYS[1], 'failed_at')
redis.call('LPUSH', KEYS[3], ARGV[1])
return 1
`)
