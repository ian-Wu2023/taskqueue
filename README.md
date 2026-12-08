# taskqueue

[![CI](https://github.com/ian-Wu2023/taskqueue/actions/workflows/ci.yml/badge.svg)](https://github.com/ian-Wu2023/taskqueue/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/go-1.26-00ADD8?logo=go)
![Redis](https://img.shields.io/badge/redis-7.x-DC382D?logo=redis&logoColor=white)

A distributed task queue and job scheduler in Go, backed by Redis. Producers submit jobs over HTTP or the CLI; horizontally scalable worker processes execute them with **at-least-once delivery**, automatic retries with exponential backoff, delayed scheduling, a dead-letter queue, and crash recovery, all driven by atomic Lua scripts.

```console
$ docker compose up -d
$ docker compose exec api tq-cli stats
QUEUE     READY  PROCESSING  SCHEDULED  DEAD
default   0      1           1          1
TOTAL     0      1           1          1

workers: 2 active (0 draining)
```

## Features

- **Reliable delivery.** Dequeued jobs are *leased*, not removed. If a worker crashes mid-job, its lease expires and the job is redelivered. Lease tokens stop a stale worker from acknowledging a job that has since been handed to someone else.
- **Retries with exponential backoff and jitter.** `delay = base · 2^retryCount + jitter`, capped. Once `RetryCount ≥ MaxRetries`, the job moves to the **dead-letter queue** with its last error and failure time preserved.
- **Delayed and scheduled jobs.** `EnqueueIn(5m)` / `EnqueueAt(t)` share a sorted set with retry backoffs; a poller promotes due jobs atomically.
- **Bounded worker pool.** Configurable concurrency, strict queue priorities (`critical,default,low`), routing by job type, panic recovery, per-job timeouts, and lease heartbeats for long jobs.
- **Graceful shutdown.** On `SIGTERM` a worker stops fetching, drains in-flight jobs, and after a deadline requeues whatever is left **without spending a retry**.
- **Poison-pill protection.** A job that repeatedly crashes its worker uses up its retries and ends in the DLQ instead of looping forever.
- **Operator tooling.**
  - **Worker registry:** each worker publishes a liveness record with a TTL, so dead nodes disappear on their own.
  - **REST API:** health, stats, workers, DLQ list and retry, and job submission.
  - **`tq-cli`:** a command-line client for the API.
- **Production hygiene.**
  - **Runtime:** a distroless non-root image and Redis with AOF + RDB persistence.
  - **API:** request size limits and an optional bearer token.
  - **CI:** a race detector run against real Redis on every push.

## Architecture

```mermaid
flowchart LR
    producer["Producers<br/>tq-cli · pkg/client · curl"]
    api["REST API<br/>cmd/server"]
    workers["Worker pool × N<br/>bounded concurrency<br/>handlers by job type"]

    subgraph redis["Redis · every transition is one atomic Lua script"]
        direction TB
        sched[("Scheduled<br/>ZSET by run-at")]
        ready[("Ready<br/>LIST, FIFO")]
        proc[("Processing<br/>ZSET by lease deadline")]
        dlq[("Dead-letter<br/>ZSET by failed-at")]
        sched -- "due (poller)" --> ready
        ready -- "dequeue = lease" --> proc
        proc -- "nack: retry after backoff" --> sched
        proc -- "nack: retries exhausted" --> dlq
        proc -. "lease expired: worker died" .-> ready
    end

    producer -- "POST /jobs" --> api
    api -- "enqueue" --> ready
    api -- "enqueue with delay" --> sched
    proc <== "lease · ack/nack · heartbeat" ==> workers
    dlq -. "POST /dlq/{id}/retry" .-> api
```

The API also serves read-side operations (`/stats`, `/workers`, `/dlq`) straight from these structures, and workers publish liveness records (TTL keys) that `/workers` and `/stats` read.

### Job lifecycle

```mermaid
stateDiagram-v2
    direction LR
    [*] --> pending: Enqueue
    [*] --> scheduled: EnqueueIn / EnqueueAt
    scheduled --> pending: due (poller)
    pending --> active: Dequeue (lease)
    active --> completed: Ack
    active --> retrying: Nack, retries left
    active --> dead: Nack exhausted, or Permanent error
    active --> pending: lease expired (counts as an attempt)
    active --> pending: shutdown requeue (no attempt spent)
    retrying --> pending: backoff elapsed (poller)
    dead --> pending: RetryDead
    completed --> [*]
```

**Redis keys** (`tq` prefix; `Q` = queue name):

| Key | Type | Purpose |
|---|---|---|
| `tq:job:{id}` | hash | Job fields, plus `lease_id` while leased. Completed jobs expire after 24h. |
| `tq:queue:Q:pending` | list | Ready job IDs, FIFO |
| `tq:queue:Q:active` | zset | Leased job IDs, scored by lease deadline (the processing set) |
| `tq:queue:Q:scheduled` | zset | Delayed and retrying job IDs, scored by run-at time |
| `tq:queue:Q:dead` | zset | Dead-letter queue, scored by failure time |
| `tq:worker:{id}` | string | Worker liveness record (JSON) with a 15s TTL |
| `tq:workers` | zset | Index of live workers, so listing never `SCAN`s the keyspace |

## Quickstart

**Prerequisites:** Docker with Compose v2. Nothing else; Go isn't needed.

```bash
docker compose up
```

That builds the image and starts Redis (with persistence), the REST API on `:8080`, and two worker replicas. In another terminal:

```bash
# Submit jobs. The second one has an invalid payload, so it fails permanently and lands in the DLQ.
docker compose exec api tq-cli enqueue -type email:send -payload '{"to":"you@example.com","subject":"hi"}'
docker compose exec api tq-cli enqueue -type image:resize -payload '{"url":"x.png","width":0,"height":0}'
docker compose exec api tq-cli enqueue -type email:send -payload '{"to":"later@example.com"}' -delay 1m

docker compose exec api tq-cli stats         # queue depths + live workers
docker compose exec api tq-cli workers       # per-node status, throughput, failures
docker compose exec api tq-cli dlq list      # dead jobs with error reasons
docker compose exec api tq-cli dlq retry <id>

docker compose run --rm demo                 # 10,000-job benchmark with injected failures
docker compose up -d --scale worker=4        # add worker nodes
```

Or use the REST API directly:

```bash
curl -s localhost:8080/stats | jq
curl -s -XPOST localhost:8080/jobs -d '{"type":"email:send","payload":{"to":"a@b.c"},"delay":"30s"}'
```

Set `TQ_API_TOKEN` before `docker compose up` to require `Authorization: Bearer <token>` on everything except `/health`.

### Local development

Requires Go 1.26+ and Docker for Redis.

```bash
make up            # Redis only
make run-worker    # terminal 1
make run-server    # terminal 2
go run ./cmd/tq-cli stats
make test-race     # unit tests (in-process miniredis; no Docker needed)
make test-integration
make demo          # benchmark against local Redis
make help          # everything else
```

## Benchmarks

`cmd/demo` runs producers and 4 worker pools (simulated nodes) against a real Redis. It injects failures (10% of jobs fail 1–2 times before succeeding; 0.5% always fail) and reports throughput, enqueue-to-completion latency percentiles, and retry recovery. It also **verifies the delivery guarantees**: no lost jobs, every transient failure recovered, and only the poison jobs dead-lettered. If any check fails it exits non-zero, so CI runs it on every push and publishes the table in the job summary.

| Jobs | Load | Workers × concurrency | Failure mix | Throughput (jobs/s) | p50 | p95 | p99 | Recovered | Dead-lettered |
|---:|---|---|---|---:|---:|---:|---:|---:|---:|
| 10,000 | burst | 4 × 32 | 10% transient, 0.5% poison | 7,231 | 269 ms | 574 ms | 738 ms | 1,023 / 1,023 | 48 / 48 |
| 10,000 | 2,000/s | 4 × 32 | 10% transient, 0.5% poison | 1,813 | 12.1 ms | 193 ms | 266 ms | 1,023 / 1,023 | 48 / 48 |

<sub>Hardware: GitHub Actions `ubuntu-latest` runner (4 vCPU), Redis 7.4 service container, from CI run 48171143761. Regenerate with `make bench`, which prints these rows as Markdown.</sub>

**How to read the numbers:**
- **Burst** enqueues all 10k jobs at once, so its latency is mostly queueing delay. It measures peak throughput.
- **Steady** enqueues at a fixed rate below capacity, so its latency reflects per-job overhead.
- **Retried jobs** add their backoff to latency on purpose; the demo uses a 50ms base backoff.

## Design decisions and trade-offs

**Why Redis, not RabbitMQ or Kafka?**
- **What Redis gives us:**
  - **Delayed delivery and leases are just sorted sets** scored by time, so scheduling, retry backoff and crash recovery come from range queries rather than plugins.
  - **One dependency.** Most stacks already run Redis.
  - **Queue state is directly inspectable,** which is what powers the stats and DLQ API.
- **The alternatives:**
  - **RabbitMQ:** delays need the delayed-message plugin or TTL plus dead-letter-exchange tricks, and you can't cheaply list or edit what's sitting in a queue.
  - **Kafka:** it's a log, not a queue. Per-message ack, retry and delay go against its partition-offset model.
- **Costs:**
  - **Memory:** everything lives in RAM.
  - **Durability:** with `appendfsync everysec`, a hard crash can lose about 1 second of writes.
  - **Write throughput:** all writes go to a single primary.
  - **Scaling past one node:** that would mean sharding queues across Redis instances.

**Atomic Lua scripts, not `MULTI/EXEC` or `WATCH`.**
- **Why scripts:**
  - **Branching:** many transitions depend on data read in the same step. "Retry or dead-letter?" depends on `retry_count`, and Ack depends on the caller still holding the lease.
  - **`MULTI/EXEC` can't branch** on values it reads.
  - **`WATCH` retries under contention,** and contention is exactly what happens when many workers hit the same hot queue.
  - **Scripts run atomically,** in one round trip, with ordinary control flow.
- **Result:** each job sits in exactly one structure at all times. The broker conformance suite runs against both miniredis and real Redis.
- **Costs:**
  - **Blocking:** a running script blocks Redis, so every script is O(log N) or works in bounded batches (`LIMIT`).
  - **Cluster:** scripts derive job keys from IDs instead of declaring them, so Redis Cluster isn't supported (standalone and Sentinel are).

**At-least-once delivery, so handlers must be idempotent.**
- **Why not exactly once:** it's impossible without the handler's cooperation. A worker can finish the side effect and then die before it acknowledges.
- **How the system guarantees "at least once":**
  - **Leases:** each delivery has a 30s visibility timeout, extended by a heartbeat every 10s while the handler runs.
  - **Reaper:** returns jobs whose lease expired to the queue.
  - **Lease tokens:** a zombie worker's late Ack or Nack is rejected rather than corrupting the newer attempt.
- **Making handlers idempotent:** use the job ID as an idempotency key (`POST /jobs` with `"id"` returns 409 on a resubmit), upserts, or conditional writes. The demo counts duplicate executions so redeliveries are visible.

**Polling dequeue, not `BLMOVE`.**
- **Why:** taking a job and recording its lease must be one atomic step. `BLMOVE` followed by a separate `ZADD` leaves a window in which a crash loses the job where no reaper can see it.
- **The cost:** Lua can't block, so idle workers poll (default every 100ms). That latency shows up in the steady-load p50.
- **Bonus:** one script call also gives strict priority across several queues, which `BLMOVE` (one source key) can't.
- **Possible improvement:** a Pub/Sub "work available" signal would cut idle latency without giving up atomicity.

**The processing set is a sorted set, not a list.**
- **Classic pattern:** `BRPOPLPUSH` into a processing *list*. Ack is then an O(N) `LREM`, and finding expired jobs needs a scan.
- **This design:** scoring by lease deadline makes Ack an O(log N) `ZREM` and expiry detection a range query.

**Retries are decided in Redis, backoff is computed in the worker.**
- **Worker side:** retry policy is code (`RetryPolicy` interface, exponential with jitter by default).
- **Broker side:** the retry-versus-DLQ decision is made in Lua from the stored counters, so a concurrent `RetryDead` or reaper can't leave it acting on stale numbers.
- **Jitter:** added after the cap, so mass failures (say, a downstream outage) don't retry in lockstep and knock the dependency over again.

**Hung handlers are abandoned, not waited on.**
- **The problem:** `context.WithTimeout` only works if the handler checks its context.
- **The fix:** a handler still running `HardTimeoutGrace` (5s) after its deadline is abandoned. The job is recorded as failed and the worker slot freed.
- **The trade-off:** Go can't kill a goroutine, so it leaks until it returns. `Pool.Abandoned()` counts these so you can alert on it.

**Graceful shutdown doesn't punish jobs.**
- **On `SIGTERM`:** the worker stops leasing, drains for up to 30s, then cancels what's left and requeues those jobs at the front of the queue, *without* using up a retry.
- **Why:** a deploy isn't the job's fault.
- **Contrast:** a crash (expired lease) *does* count as an attempt, because the job might be what crashed the worker.

## REST API

| Method | Path | Description |
|---|---|---|
| `GET` | `/health` | Liveness and Redis connectivity (200 / 503). Never requires auth. |
| `GET` | `/stats` | Ready / processing / scheduled / dead per queue, totals, live worker count |
| `GET` | `/workers` | Each live worker's host, PID, state, in-flight, processed and failed counts |
| `GET` | `/dlq?queue=&offset=&limit=` | Dead jobs, newest first, with error and failure time. All queues if `queue` is omitted. |
| `POST` | `/dlq/{id}/retry` | Move a dead job back to its ready queue (404 if it isn't dead) |
| `POST` | `/jobs` | Enqueue `{type, payload, queue, max_retries, delay \| run_at, timeout, id}`; returns 201 with `Location` |
| `GET` | `/jobs/{id}` | Fetch a job |

**Error format:** every error is JSON, `{"error": "..."}`.

**Input limits:**
- Request bodies are capped at 1 MiB.
- Unknown fields are rejected, so a typo like `max_retry` fails loudly.

**Internal errors:** they're logged in full on the server, but clients only see `"internal error"`.

The wire types live in [`pkg/apiv1`](pkg/apiv1), shared by the server and the Go SDK in [`pkg/client`](pkg/client):

```go
c := client.New("http://localhost:8080", client.WithToken(os.Getenv("TQ_API_TOKEN")))
j, err := c.Enqueue(ctx, apiv1.EnqueueRequest{
    Type:    "email:send",
    Payload: json.RawMessage(`{"to":"a@b.c"}`),
    Delay:   "30s",
})
```

## CLI

```
tq-cli [-addr URL] [-token T] [-json] <command>

  health                     check API and Redis connectivity
  stats                      queue depths and live worker count
  workers                    list live worker processes
  dlq list [-queue q] [-offset n] [-limit n]
  dlq retry <id>             move a dead job back to its ready queue
  enqueue -type t [-payload json] [-queue q] [-delay d | -run-at t] [-max-retries n] [-timeout d] [-id id]
  job <id>                   show a job
```

Exit codes: `0` success, `1` the API call failed, `2` usage error. `-addr` and `-token` default to `$TQ_API_ADDR` and `$TQ_API_TOKEN`.

## Writing handlers

```go
mux := worker.NewMux()
mux.RegisterFunc("email:send", func(ctx context.Context, j *job.Job) error {
    var p EmailPayload
    if err := j.Decode(&p); err != nil {
        return worker.Permanent(err) // straight to the DLQ: retrying can't fix bad input
    }
    return mailer.Send(ctx, p)       // any other error is retried with backoff
})

pool := worker.NewPool(broker, mux, worker.Config{
    Queues:      []string{"critical", "default"}, // strict priority
    Concurrency: 16,
})
err := pool.Run(ctx) // blocks until ctx is cancelled, then drains gracefully
```

The example handlers live in [`internal/tasks`](internal/tasks).

## Project layout

```
cmd/
  server/        REST API server
  worker/        worker process (pool + scheduler + registry heartbeat)
  tq-cli/        operator CLI
  demo/          end-to-end benchmark with self-checks
internal/
  queue/         Broker interfaces, Redis implementation, Lua scripts
  worker/        pool, handler mux, retry policies
  scheduler/     poller: promotes due jobs, reaps expired leases
  api/           HTTP handlers and middleware
  tasks/         example handlers (email:send, image:resize)
pkg/
  job/           Job model (public)
  apiv1/         REST wire types (public)
  client/        Go SDK for the REST API (public)
deploy/redis/    Redis config (AOF + RDB, noeviction)
```

## Testing

- **One broker conformance suite** covers FIFO order, leases, zombie acks, poison pills, backoff scores, DLQ contents, scheduling, the registry, and concurrent consumers and pollers. It runs twice: on in-process [miniredis](https://github.com/alicebob/miniredis) for fast unit tests, and on real Redis with `-tags=integration`.
- **Pool tests** cover concurrency limits, retry timing, timeouts, hung handlers, heartbeats, lease loss, broker outages, and both shutdown paths.
- **The real `worker` binary** is built and sent `SIGTERM` mid-job; the tests assert its exit code and what happened to the job.
- **API, SDK and CLI tests** run against the real HTTP stack.
- **CI** runs `golangci-lint`, `go test -race` against a Redis service container, the 10k-job demo, and a `docker compose` smoke test of the quickstart.

## Limitations and roadmap

- **No Redis Cluster** (see the Lua trade-off above). Sharding queues across instances would be the scaling path.
- **No metrics endpoint.** Prometheus counters and histograms (queue depth, latency, retries) are the obvious next step, and the data is already tracked.
- **Polling latency when idle.** A Pub/Sub wake-up signal would remove it.
- **Missing scheduling features:** no periodic (cron) jobs, unique-job deduplication windows, or per-job priority within a queue.
- **Handlers are compiled into the worker binary;** there's no plugin system.
