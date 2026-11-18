# RedisWebAPI

**Learn Redis by adding caching, messaging, and coordination to a SQL Server-backed .NET 10 API.**

RedisWebAPI is the hands-on companion to a 25-lesson Redis learning track. Start with a product lookup, see a cache miss become a hit, then update the product and verify that the next read comes from SQL Server. The same project includes small experiments for Redis Pub/Sub, Streams, distributed locks, and rate limiting.

[Quick start](#quick-start) · [Cache walkthrough](#cache-walkthrough) · [API reference](#api-reference) · [25-lesson learning record](#25-lesson-learning-record) · [PharSightV2](#next-step-pharsightv2)

## Architecture

```mermaid
flowchart LR
    Client["HTTP client"] --> API["ASP.NET Core Minimal API"]
    API --> SQL[("SQL Server · Products")]
    API --> Redis[("Redis or Memurai")]
    Redis --> Workers["Pub/Sub subscriber and Stream worker"]
    SQL --> Filters["In-memory membership filters"]
    Workers --> Filters
```

SQL Server owns product records and enforces unique IDs. Redis stores cache entries, product-change messages, locks, and rate counters. Each API process keeps its own Bloom and Counting Bloom filters.

- [Program.cs](Program.cs) registers the services, initializes Redis and the filters, and maps the endpoints.
- [ProductService.cs](Services/ProductService.cs) runs parameterized SQL queries through Microsoft.Data.SqlClient.
- [Services/](Services/) contains the cache, messaging, filter, lock, and rate-limit implementations.
- [Models/](Models/) contains the product and change-message models.
- [RedisWebAPI.http](RedisWebAPI.http) contains requests from the learning exercises. Use the route table below for the current API and the walkthrough for a clean run.

## Quick start

Use the .NET 10 SDK, a running Redis-compatible server with Streams support, and SQL Server. The original Windows setup uses Memurai on port 6379 and SQL Server LocalDB. The project pins StackExchange.Redis 3.1.31 in [RedisWebAPI.csproj](RedisWebAPI.csproj).

### 1. Prepare a local database

Run this script on your development SQL Server instance to create the sample schema and seed one product. On an existing database, check that the schema and sample ID are suitable before running the script.

```sql
IF DB_ID(N'RedisLearningDB') IS NULL
    CREATE DATABASE RedisLearningDB;
GO

USE RedisLearningDB;
GO

IF OBJECT_ID(N'dbo.Products', N'U') IS NULL
BEGIN
    CREATE TABLE dbo.Products
    (
        Id INT NOT NULL PRIMARY KEY,
        Name NVARCHAR(100) NOT NULL,
        Price DECIMAL(18, 2) NOT NULL,
        IsActive BIT NOT NULL
    );
END;

IF NOT EXISTS (SELECT 1 FROM dbo.Products WHERE Id = 1001)
    INSERT INTO dbo.Products (Id, Name, Price, IsActive)
    VALUES (1001, N'Product A', 350.00, 1);
```

### 2. Configure and run

From the repository root in PowerShell, set the two connection strings. Replace the SQL string if you use an instance other than LocalDB.

```powershell
$env:ConnectionStrings__Redis = 'localhost:6379'
$env:ConnectionStrings__SqlServer = 'Server=(localdb)\MSSQLLocalDB;Database=RedisLearningDB;Integrated Security=True;TrustServerCertificate=True'

memurai-cli PING  # Use redis-cli PING with Redis
dotnet restore
dotnet build
dotnet run --launch-profile http
```

Expect `PONG` and an API listener at `http://localhost:5289`. Startup initializes the `api-product-workers` consumer group, subscribes to `product-changes`, and loads product IDs from SQL Server into both filters. If startup fails, check that both services are reachable and that the configured database contains `Products`. Keep real credentials outside tracked configuration.

## Cache walkthrough

Run these commands in a second PowerShell session against your local development stack. Substitute `redis-cli` if you use Redis.

```powershell
$base = 'http://localhost:5289'
memurai-cli DEL product:1001

Invoke-RestMethod "$base/api/product/1001"  # CACHE MISS, reads SQL
Invoke-RestMethod "$base/api/product/1001"  # CACHE HIT
memurai-cli TTL product:1001

$body = @{ name = 'Product A Updated'; price = 450.00; isActive = $true } |
    ConvertTo-Json
Invoke-RestMethod "$base/api/product/1001" -Method Put -ContentType 'application/json' -Body $body

memurai-cli GET product:1001              # (nil) before another read
Invoke-RestMethod "$base/api/product/1001"  # CACHE MISS, returns updated data
```

The GET handler checks Redis before SQL. On a miss it takes a single process-wide `SemaphoreSlim`, checks Redis again, and loads the product from SQL. A successful lookup gets a randomized TTL of **240–360 seconds**. An absent row is cached as `__NOT_FOUND__` for **59 seconds** and returns **404**. Try a known-unused ID twice to see the negative-cache path. The semaphore serializes cold reads across product IDs within one process.

PUT updates SQL first and then removes the Redis key. POST and DELETE also invalidate cache entries, and publish `created` or `deleted` to Pub/Sub. A successful POST clears any negative-cache marker for the new ID. These are separate operations across SQL Server and Redis, so failures and concurrent reads can leave temporary inconsistencies.

## API reference

### Product routes

| Method | Route | Behavior |
| --- | --- | --- |
| GET | `/api/product/{id}` | Read through the cache. Returns 200 or 404. |
| POST | `/api/product` | Insert a product. Returns 201 or 409 for a duplicate ID. |
| PUT | `/api/product/{id}` | Update an existing product and invalidate its cache key. The route ID takes precedence. |
| DELETE | `/api/product/{id}` | Delete an existing product, publish a change, and invalidate the key. |

POST accepts `id`, `name`, `price`, and `isActive`. For PUT, use the body in the walkthrough. Product paths use singular `product`.

### Learning routes

| Method | Route | Experiment |
| --- | --- | --- |
| GET | `/api/bloom-test/{id}` | Check standard Bloom filter membership. |
| GET | `/api/bloom-test/false-positives` | Sample possible matches for the filter exercise. |
| GET | `/api/counting-bloom-test` | Demonstrate addition and removal. |
| GET | `/api/counting-bloom-check/{id}` | Check local Counting Bloom membership. |
| POST | `/api/counting-bloom-rebuild` | Reload Counting Bloom membership from SQL. |
| POST | `/api/counting-bloom-concurrent-test` | Exercise concurrent additions. |
| POST | `/api/counting-bloom-concurrent-remove-test` | Exercise concurrent removals. |
| POST | `/api/counting-bloom-rebuild-test` | Exercise a filter rebuild. |
| POST | `/api/pubsub-test/{productId}/{action}` | Publish a sample Pub/Sub message. |
| POST | `/api/stream-publish/{productId}/{action}` | Append a sample Stream event. |
| POST | `/api/stream-process/{consumerName}` | Manually process a batch alongside the hosted consumer. |
| POST | `/api/distributed-lock-test/{productId}` | Hold a 15-second lease during an 8-second operation. Overlapping requests for the same ID can return 409. |
| GET | `/api/rate-limit-test/{clientId}` | Allow five requests per 60-second window. The sixth returns 429. |

Use a disposable local database and Redis instance for the learning routes. Some exercises modify the process’s filter state or add sample messages without changing SQL.

## Redis behavior you can inspect

| Feature | Key or channel | What to look for |
| --- | --- | --- |
| Cache-aside | `product:{id}` | `GET product:1001` and `TTL product:1001` after reads and writes. |
| Pub/Sub | `product-changes` | Active subscribers apply `created` and `deleted` to their local Counting Bloom filters. Reconnection triggers a SQL-backed rebuild. |
| Streams | `product-changes-stream` | The hosted worker reads new messages in `api-product-workers`, applies recognized actions, and acknowledges them. |
| Distributed lock | `lock:product:{id}` | Acquire with set-if-absent and expiry. Release requires the same ownership token. |
| Rate limiting | `rate-limit:{clientId}` | A Lua script increments the counter and sets expiration on its first increment. |

The filters answer **possibly present** or **absent from this filter**. Membership can diverge from SQL after a missed message, and the standard Bloom filter cannot remove individual IDs. Both start with small learning-oriented defaults. The Counting Bloom implementation also retains a set of added values to guard against duplicate additions and incorrect removals.

Pub/Sub delivers to connected subscribers. A shared Stream group distributes work across consumers, so one group does not update every instance’s local filter. Inspect Stream state with `XINFO GROUPS product-changes-stream` and `XPENDING product-changes-stream api-product-workers`. On a new stream, the initialization entry itself can remain pending because it lacks `ProductId` and `Action`. The worker reads new messages and has no automatic pending-entry recovery.

For local operations practice, use `INFO stats`, `INFO memory`, `CLIENT LIST`, and `SLOWLOG GET 10`. Redis-wide keyspace hit ratios include activity outside product caching. For application measurements, track product-cache hits, SQL calls, and request latency separately.

## 25-lesson learning record

| Lessons | Topic | What the exercise covered |
| --- | --- | --- |
| 1–3 | Redis connectivity, cache-aside, invalidation | Connect to Memurai, read products through Redis, and invalidate after SQL updates. |
| 4–8 | TTL, jitter, negative caching, verification, concurrency | Spread expiration, cache misses for absent rows, and avoid duplicate cold loads within a process. |
| 9–12 | Data structures, Streams basics, expiry practice, dependency review | Practice Strings, Hashes, Lists, Sets, Sorted Sets, stream groups, expiry commands, and NuGet auditing. |
| 13–15 | Bloom filter, API integration, Counting Bloom filter | Check possible membership, remove tracked IDs, and rebuild from SQL. The recorded false-positive exercise observed 3 possible matches in 100,000 candidates, or 0.003% for that run. |
| 16–18 | Pub/Sub, multiple instances, reconnection | Observe product events across two API processes and rebuild local state after reconnecting. |
| 19–20 | Advanced Streams CLI and .NET worker | Practice pending entries, acknowledgment, and claiming in the CLI, then publish and consume events in .NET. |
| 21–23 | Distributed locks, rate limits, invalidation | Observe one contested lock request return 409, the sixth rate-limited request return 429, and a fresh product read after PUT. |
| 24–25 | Monitoring and integration review | Inspect Redis diagnostics and complete the course’s final .NET build and startup check. |

## Production considerations

- **Availability and consistency.** Startup needs Redis and SQL Server. Request-path cache helpers handle Redis connection exceptions, while SQL writes, Pub/Sub publication, and cache invalidation can fail independently. Define recovery and stale-read behavior before reusing the pattern.
- **Event recovery.** Add retention, pending-message recovery, and idempotent processing where delivery matters. Use an outbox or reconciliation when changes must survive a failure between SQL and Redis.
- **Coordination boundaries.** The cache semaphore is process-wide. A Redis lock can expire during work, and the rate-limit demo accepts a caller-supplied ID. Use authoritative identity and choose lock guarantees for the workload.
- **Operational controls.** Keep learning endpoints in development environments. Plan Redis ACLs, network boundaries, transport security, health checks, and separate retention or eviction requirements for cache keys and streams.

## Next step: PharSightV2

The planned follow-on is to apply the cache-aside pattern to a read-heavy .NET and SQL Server workflow in PharSightV2. A stable product-detail or master-data lookup is a candidate. Measure SQL call volume and request latency, define invalidation for successful writes or approved changes, and test stale reads and Redis downtime before widening the rollout.
