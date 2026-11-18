# RedisWebAPI — Redis Learning with .NET 10 and SQL Server

A hands-on **25-lesson Redis learning project** built with **ASP.NET Core .NET 10 Minimal APIs**, **SQL Server**, **StackExchange.Redis**, and **Memurai (Redis-compatible server for Windows)**.

The project demonstrates Redis caching, expiration, concurrency control, probabilistic membership checks, Pub/Sub, Streams, distributed locking, rate limiting, and operational monitoring. It is a **learning/reference implementation**, not a production-hardened distributed system.

> **Next learning goal:** Explore Redis caching patterns for existing enterprise applications built with .NET and SQL Server. Production-oriented integration is planned; it is **not part of the completed RedisWebAPI implementation**.

## 1. Technology stack

| Component | Technology |
| --- | --- |
| API | ASP.NET Core Minimal API, .NET 10 |
| Language | C# |
| Primary database | SQL Server LocalDB (`RedisLearningDB`) |
| Redis-compatible server | Memurai on Windows (`localhost:6379`) |
| Redis client | StackExchange.Redis 3.1.31 |
| Development tools | Visual Studio Code, PowerShell/CMD, Memurai CLI |
| HTTP testing | VS Code REST Client (`RedisWebAPI.http`) |

The API was tested at `http://localhost:5289`; a second instance was also used on port `5290` for multi-instance messaging exercises.

## 2. Architecture

```mermaid
flowchart TD
    Client[HTTP Client / REST Client] --> API[ASP.NET Core Minimal API]
    API --> Cache[RedisCacheService]
    Cache <--> Redis[(Memurai / Redis)]
    API --> Products[ProductService]
    Products <--> SQL[(SQL Server / RedisLearningDB)]
    API --> Publisher[Pub/Sub Publisher]
    Publisher --> Redis
    Redis --> Subscriber[Pub/Sub Subscriber]
    API --> StreamPublisher[Redis Stream Publisher]
    StreamPublisher --> Redis
    Redis --> StreamWorker[Background Stream Consumer]
    API --> Bloom[Bloom / Counting Bloom Filters]
    API --> Lock[Distributed Lock Service]
    Lock --> Redis
    API --> Rate[Rate Limit Service]
    Rate --> Redis
```

**SQL Server is the source of truth** for product records. Redis is used for cached reads and coordination. Bloom filters are probabilistic helpers and do not replace database validation.

## 3. Local setup

### Prerequisites

- Windows with .NET 10 SDK
- SQL Server LocalDB (or an appropriately configured SQL Server instance)
- Memurai installed and running
- VS Code (optional) and a REST client

### Run

From PowerShell:

```powershell
cd D:\Learning\RedisLearning\RedisWebAPI
dotnet restore
dotnet build
dotnet run
```

Verify Redis from CMD:

```text
memurai-cli
PING
```

Expected reply: `PONG`.

Typical successful startup logs:

```text
Redis Stream consumer group ready: api-product-workers
Redis Pub/Sub subscribed to channel: product-changes
Bloom Filter initialized with 7 product IDs.
Counting Bloom Filter initialized with 7 product IDs.
Redis Stream background consumer started: worker-...
Now listening on: http://localhost:5289
Application started.
```

The number of initialized products depends on the current SQL data.

### Configuration

The learning setup uses:

- Redis: `localhost:6379`
- SQL database: `RedisLearningDB`
- SQL instance used during development: `(localdb)\MSSQLLocalDB`

The project reads its Redis connection from `ConnectionStrings:Redis` in `appsettings.json`. Configure SQL Server using the connection-string key expected by your current `ProductService` implementation. **Do not commit passwords, production connection strings, or secrets to Git.** Use environment variables or user secrets when needed.

### SQL schema

The learning database contains a `Products` table with these fields:

| Column | Type | Purpose |
| --- | --- | --- |
| `Id` | `INT` primary key | Product ID |
| `Name` | `NVARCHAR(100)` | Product name |
| `Price` | `DECIMAL(18,2)` | Product price |
| `IsActive` | `BIT` | Active flag |

Example verification query:

```sql
USE RedisLearningDB;
SELECT Id, Name, Price, IsActive
FROM dbo.Products
WHERE Id = 1001;
```

## 4. Learning progress — 25 lessons

All 25 lessons in the learning plan were completed. The last lesson verified the final build and application startup; production-hardening work remains separate.

| Lesson | Topic | Key outcome |
| --- | --- | --- |
| 1 | Redis basics and connectivity | Connected .NET API to Memurai |
| 2 | Cache-aside reads | Product GET using Redis before SQL |
| 3 | Cache invalidation | Product updates invalidate cached values |
| 4 | Time-to-live (TTL) | Automatic expiration for cache entries |
| 5 | TTL jitter | Randomized expiration to reduce simultaneous expiry |
| 6 | Negative caching | Cache not-found results for short periods |
| 7 | Negative-cache verification | Confirmed repeated missing IDs avoid repeated SQL lookups |
| 8 | Concurrency / single flight | `SemaphoreSlim` prevents duplicate cache rebuilds in one process |
| 9 | Redis data structures | Strings, Hashes, Lists, Sets, Sorted Sets |
| 10 | Redis Streams fundamentals | `XADD`, consumer groups, reading messages |
| 11 | Expiration practice | `SET`, `EXPIRE`, `TTL` |
| 12 | Package security checks | Reviewed .NET dependency vulnerabilities |
| 13 | Bloom Filter | Probabilistic membership checks |
| 14 | Bloom Filter API integration | Membership checks and product creation validation |
| 15 | Counting Bloom Filter | Add, remove, and rebuild membership counters |
| 16 | Redis Pub/Sub | Product-change event publishing and subscribing |
| 17 | Multi-instance Pub/Sub | Verified messages across API instances |
| 18 | Redis reconnection | Rebuilt local filter state after reconnection |
| 19 | Advanced Streams CLI | Pending entries, ACK, CLAIM, AUTOCLAIM |
| 20 | Redis Streams in .NET | Publisher, consumer group, hosted background worker |
| 21 | Distributed locking | `SET NX`-style lock acquisition and safe token release |
| 22 | Rate limiting | Atomic fixed-window counter using Lua; HTTP 429 |
| 23 | Cache invalidation strategies | Verified update → key deletion → fresh GET |
| 24 | Monitoring and security | `INFO`, `CLIENT LIST`, `SLOWLOG`, configuration inspection |
| 25 | Final integration review | Successful build and startup of Redis-enabled services |

## 5. Product caching: cache-aside

The product GET endpoint is **singular**:

```http
GET http://localhost:5289/api/product/1001
```

Read flow:

1. Look for `product:1001` in Redis.
2. If a cached product exists, deserialize and return it (**CACHE HIT**).
3. If absent, acquire an in-process `SemaphoreSlim` and check Redis again.
4. Fetch the product from SQL Server (**CACHE MISS**).
5. Cache the product with a randomized TTL and return it.
6. If the product does not exist, cache a short-lived not-found marker and return HTTP 404.
7. Always release the semaphore in `finally`.

Example terminal output:

```text
call
CACHE MISS
Getting product from SQL Server...
Cache TTL: 353 seconds.
Product stored in Redis.
call
CACHE HIT
```

Example Redis inspection:

```redis
GET product:1001
TTL product:1001
```

An observed cached value was:

```json
{"Id":1001,"Name":"Product A","Price":350.00,"IsActive":true}
```

**TTL jitter:** the product cache used a randomized lifetime from **240 to 360 seconds** in the reviewed GET implementation.

**Negative caching:** a missing product returns HTTP 404 and stores a temporary not-found marker. In the reviewed code, the TTL was **59 seconds**, although an older log message incorrectly said 30 seconds. Keep logging consistent with the actual TTL.

**Concurrency note:** `SemaphoreSlim` protects a single API process; it does not coordinate cache rebuilds across multiple instances.

## 6. Product update and invalidation

The PUT route used for the successful Lesson 23 test was:

```http
PUT http://localhost:5289/api/product/1001
Content-Type: application/json

{
  "id": 1001,
  "name": "Product A Updated",
  "price": 450.00,
  "isActive": true
}
```

Verified results:

- PUT returned **HTTP 200** with the updated product.
- `GET product:1001` in Memurai CLI returned **`(nil)`** after the update, showing the cache entry was removed.
- A subsequent GET returned the updated product with **HTTP 200**.

```json
{
  "id": 1001,
  "name": "Product A Updated",
  "price": 450.00,
  "isActive": true
}
```

The recommended order is **commit the SQL change successfully, then invalidate the related Redis cache key**. This is not an atomic cross-system transaction; handle invalidation failures, concurrent reads, and eventual consistency in production.

## 7. Redis data structures

Useful CLI examples:

```redis
SET user:1 "Jaydeep"
GET user:1
EXPIRE user:1 120
TTL user:1

HSET product:1 name "Product A" price "350"
HGET product:1 name
HGETALL product:1

LPUSH recent-products 1001 1002
LRANGE recent-products 0 -1

SADD active-products 1001 1002
SMEMBERS active-products
SREM active-products 1002

ZADD product-rankings 10 1001 20 1002
ZRANGE product-rankings 0 -1 WITHSCORES
```

Redis string values and set members are case-sensitive: `jaydeep` and `Jaydeep` are distinct.

## 8. Bloom Filter and Counting Bloom Filter

### Bloom Filter

A Bloom Filter can quickly answer **definitely not present** or **possibly present**. It may have false positives but should not have false negatives when correctly maintained for the relevant data set.

The learning exercise tested **100,000** candidate values and observed **3 possible matches**; the reported false-positive percentage was **0.003%** for that test.

Endpoints implemented during the course included:

```http
GET http://localhost:5289/api/bloom-check/1001
```

### Counting Bloom Filter

Counting Bloom Filters use counters, allowing removal when carefully implemented. The project added endpoints for checking, deleting, and rebuilding the local filter:

```http
GET http://localhost:5289/api/counting-bloom-check/1001
DELETE http://localhost:5289/api/counting-bloom-delete/5001
POST http://localhost:5289/api/counting-bloom-rebuild
```

The filters were initialized from SQL Server at application startup. The final startup log showed **7 product IDs** loaded into each filter.

**Important:** these filters are in-memory per API instance. They are not authoritative; a membership result must not replace SQL uniqueness or existence checks. Cross-instance event delivery, reconnects, and message loss require special care.

## 9. Redis Pub/Sub

The project publishes product-change notifications on the channel:

```text
product-changes
```

A subscriber receives changes and updates its local Counting Bloom Filter. The exercise used two API instances to verify event propagation, and implemented reconnection handling that rebuilds the local filter from SQL after Redis reconnects.

**Limitation:** Pub/Sub is **at-most-once / fire-and-forget**. A disconnected subscriber can miss events. A rebuild from the authoritative SQL database helps recover state, but reconnection and synchronization races still need production design.

## 10. Redis Streams

Stream key:

```text
product-changes-stream
```

Learning consumer groups:

- `product-workers` — CLI exercises
- `api-product-workers` — .NET API background consumer

Example CLI operations:

```redis
XADD product-changes-stream * ProductId 17001 Action created
XRANGE product-changes-stream - +
XLEN product-changes-stream
XINFO GROUPS product-changes-stream
XINFO CONSUMERS product-changes-stream api-product-workers
XPENDING product-changes-stream api-product-workers
```

Additional operations practiced: `XREAD`, `XGROUP CREATE`, `XREADGROUP`, `XACK`, `XCLAIM`, and `XAUTOCLAIM`.

### .NET services

- `RedisStreamPublisher` publishes `{ ProductId, Action }` events.
- `RedisStreamConsumer` reads a consumer group, updates the Counting Bloom Filter, and acknowledges successfully processed messages.
- `RedisStreamBackgroundService` polls periodically and logs processing errors.

Learning/test endpoints:

```http
POST http://localhost:5289/api/stream-publish/17001/created
POST http://localhost:5289/api/stream-process/test-worker
```

The background worker was verified processing events automatically. `XPENDING` for `api-product-workers` returned **0** after processing in the exercise.

**Production limitations:** messages delivered to one consumer in a consumer group are **not broadcast** to every instance. Add pending-message recovery, retries, poison-message/dead-letter handling, idempotency, retention policies, and an appropriate event/outbox strategy. Avoid publishing fake product IDs into the production membership pipeline.

## 11. Distributed locking

`RedisDistributedLockService` uses a unique token and a Redis lock key such as:

```text
lock:product:18001
```

It attempts acquisition with a set-if-not-exists operation and an expiration. Release checks ownership using the token.

Test endpoint:

```http
POST http://localhost:5289/api/distributed-lock-test/18001
```

In the learning test, the lock TTL was **15 seconds**, and the simulated operation lasted **8 seconds**. Two overlapping requests for the same product produced:

- One successful request
- One **HTTP 409 Conflict** with `This product is already being processed.`
- Log: `Lock release for Product 18001: True`

**Production note:** lock expiration, Redis failover, and long-running work can break mutual exclusion. Consider renewal, fencing tokens, idempotent operations, and database constraints for critical workflows.

## 12. Redis rate limiting

`RedisRateLimitService` implements an atomic **fixed-window** counter with Lua:

1. `INCR` the client counter.
2. On the first request, apply `PEXPIRE` for the window.
3. Allow requests while the count is within the configured limit.
4. Return HTTP 429 after the limit is exceeded.

Learning endpoint:

```http
GET http://localhost:5289/api/rate-limit-test/client-1001
```

Configured learning limit: **5 requests per 60 seconds**.

Verified sixth-request response:

```http
HTTP/1.1 429 Too Many Requests
Content-Type: application/json; charset=utf-8

{
  "message": "Too many requests. Please try again later.",
  "clientId": "client-1001",
  "requestCount": 6,
  "limit": 5
}
```

**Production note:** do not trust a freely chosen route parameter as a client identity. Use a validated authenticated principal or trusted API key, consider `Retry-After` and rate-limit response headers, and choose a rate-limiting algorithm appropriate for the traffic pattern.

## 13. Monitoring and diagnostics

Commands practiced:

```redis
INFO server
INFO memory
INFO stats
INFO clients
CLIENT LIST
SLOWLOG GET 10
CONFIG GET maxmemory
CONFIG GET maxmemory-policy
CONFIG GET requirepass
```

Observed local Memurai snapshot from November 2026:

| Metric | Observed value |
| --- | --- |
| Memurai version | `8.1.242` |
| Redis compatibility version | `8.2.7` |
| Mode | Standalone |
| Bound listener | `127.0.0.1:6379` |
| Used memory | `1.48M` |
| Max memory | `8.00G` |
| Memory policy | `noeviction` |
| Keyspace hits | `3010` |
| Keyspace misses | `16` |
| Keyspace hit ratio | **99.47%** |
| Expired keys | `3` |
| Evicted keys | `0` |
| Rejected connections | `0` |
| Connected clients | `2` |
| Pub/Sub channels | `1` |
| Recent slow-log entries | Empty |
| Legacy `requirepass` | Empty |

The hit ratio is `3010 / (3010 + 16) × 100 ≈ 99.47%`. These are **Redis-wide key lookup statistics**, not exclusively the product-cache hit rate or a production performance benchmark.

**Configuration considerations:** `noeviction` rejects memory-growing writes at the memory limit. A cache-only instance might use an eviction policy such as `allkeys-lru`, but this project also uses Streams and other data that may require retention. Do not change eviction settings without classifying your data. The development listener was bound to localhost; production should use appropriate authentication/ACLs, network restrictions, and transport security.

## 14. Troubleshooting notes

### HTTP 404 caused by an incorrect route

The actual GET route is:

```http
GET /api/product/1001
```

Calling `/api/products/1001` (plural) returned HTTP 404 **before entering the endpoint**. Correcting the URL returned HTTP 200.

### Redis key missing

```redis
GET product:1001
```

`(nil)` can mean the key is absent, expired, or was invalidated. It does **not**, by itself, prove the SQL product is missing.

### Check product in SQL Server

```sql
SELECT Id, Name, Price, IsActive
FROM dbo.Products
WHERE Id = 1001;
```

### Check API cache behavior

Look for:

```text
CACHE MISS
Getting product from SQL Server...
Product stored in Redis.
CACHE HIT
```

### Dependency security

The course included a NuGet vulnerability scan and review of an `Microsoft.AspNetCore.OpenApi` package warning. Recheck dependencies periodically:

```powershell
dotnet list package --vulnerable
```

Use the equivalent command supported by your installed SDK if this syntax is deprecated.

## 15. Final verification

The final lesson successfully ran:

```powershell
dotnet build
dotnet run
```

Observed build output:

```text
RedisWebAPI net10.0 succeeded
Build succeeded in 4.0s
```

Observed startup:

```text
Redis Stream consumer group ready: api-product-workers
Redis Pub/Sub subscribed to channel: product-changes
Bloom Filter initialized with 7 product IDs.
Counting Bloom Filter initialized with 7 product IDs.
Redis Stream background consumer started: worker-...
Now listening on: http://localhost:5289
Application started.
```

This verifies **compilation and startup**, not every possible production failure mode. Individual API exercises were verified during the course.

## 16. Production-hardening backlog

Before using these patterns for critical business workloads:

- [ ] Add Redis health checks, structured logs, and application-level cache hit/miss metrics.
- [ ] Handle Redis outages with an explicit fallback strategy for noncritical caching.
- [ ] Ensure database commits and cache invalidation are coordinated, with retry/reconciliation mechanisms.
- [ ] Avoid stale cache repopulation during concurrent reads and writes.
- [ ] Add durable event delivery/outbox where event loss is unacceptable.
- [ ] Recover pending Stream messages and implement retries, dead-letter handling, and idempotency.
- [ ] Review consumer-group semantics before updating per-instance in-memory state.
- [ ] Validate distributed lock lifetime and fencing requirements.
- [ ] Secure Redis with appropriate authentication, ACLs, network boundaries, and TLS where available.
- [ ] Separate ephemeral cache keys from durable Streams or configure eviction/retention accordingly.
- [ ] Remove or protect learning-only endpoints before deployment.
- [ ] Add integration tests, load tests, and failure/reconnection tests.

## 17. Future work: Redis integration in production environments (planned)

The next learning phase is to evaluate Redis integration patterns for **production .NET + SQL Server environments**. Start with low-risk, read-heavy workflows and measure improvements before expanding. These are proposed practices, not features already deployed in production.

Suggested phased plan:

1. **Identify candidate queries:** select frequently requested, expensive, read-heavy product/master-data endpoints.
2. **Measure baseline:** SQL query duration, request latency, request volume, and response size.
3. **Introduce cache-aside:** stable cache keys, serialization, and reasonable TTLs.
4. **Add safe invalidation:** invalidate on successful product/master-data changes and approved workflows.
5. **Account for multi-instance deployments:** decide whether Pub/Sub, durable events, or SQL-based reconciliation is required.
6. **Instrument and test:** cache hit rate, stale-read behavior, Redis downtime, and data correctness.
7. **Roll out incrementally:** use configuration or feature flags and keep SQL Server authoritative.

Potential candidates to **evaluate** (not yet implemented): product details, stable master lookups, read-heavy paging endpoints, and approved data views. Avoid caching highly dynamic approval/decision state without a precise invalidation and consistency design.

## 18. Git commands

Place this content in the repository root as `README.md`, then run:

```powershell
cd D:\Learning\RedisLearning\RedisWebAPI
git status
git add README.md
git commit -m "docs: document Redis learning project and 25 lessons"
git push
```

Run `git push` only after confirming your intended branch and remote are configured. Review `git status` to avoid accidentally committing secrets or unrelated changes.

---

**Status:** 25/25 Redis learning lessons completed; final .NET 10 build and application startup verified. **Next:** Explore production-environment Redis integration, starting with a carefully chosen cache-aside use case.
