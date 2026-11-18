using System.Text.Json;
using RedisWebAPI.Models;
using RedisWebAPI.Services;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// --------------------------------------------------
// Redis Configuration
// --------------------------------------------------
string? redisConnection = builder.Configuration.GetConnectionString("Redis");

// --------------------------------------------------
// Add services to the container.
// --------------------------------------------------
builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect(redisConnection + ",abortConnect=false"));

// --------------------------------------------------
// Add custom services
// --------------------------------------------------
builder.Services.AddSingleton<RedisCacheService>();
builder.Services.AddScoped<ProductService>();

//--------------------------------------------------
// Bloom Filter Configuration
//--------------------------------------------------
builder.Services.AddSingleton<BloomFilter>();
builder.Services.AddSingleton<CountingBloomFilter>();

// --------------------------------------------------
// Add ProductChangePublisher and ProductChangeSubscriber
// --------------------------------------------------
builder.Services.AddSingleton<ProductChangePublisher>();
builder.Services.AddSingleton<ProductChangeSubscriber>();

// --------------------------------------------------
// Add Redis Stream Publisher and Consumer
// --------------------------------------------------
builder.Services.AddSingleton<RedisStreamPublisher>();
builder.Services.AddSingleton<RedisStreamConsumer>();

//--------------------------------------------------
// Add Redis Stream Background Service
//--------------------------------------------------
builder.Services.AddHostedService<RedisStreamBackgroundService>();

//--------------------------------------------------
// Add Redis Distributed Lock Service
//--------------------------------------------------
builder.Services.AddSingleton<RedisDistributedLockService>();

//--------------------------------------------------
// Add Redis Rate Limit Service
//--------------------------------------------------
builder.Services.AddSingleton<RedisRateLimitService>();

// --------------------------------------------------
// Build Application
// --------------------------------------------------
var app = builder.Build();

// Initialize Redis Stream Consumer Group
var redisStreamConsumer = app.Services.GetRequiredService<RedisStreamConsumer>();

await redisStreamConsumer.InitializeAsync();

// --------------------------------------------------
// Start ProductChangeSubscriber
// --------------------------------------------------
var productChangeSubscriber = app.Services.GetRequiredService<ProductChangeSubscriber>();

await productChangeSubscriber.StartAsync();

// --------------------------------------------------
// Initialize Bloom Filter with Product IDs
// --------------------------------------------------
using (var scope = app.Services.CreateScope())
{
    var productService = scope.ServiceProvider
        .GetRequiredService<ProductService>();

    var bloomFilter = scope.ServiceProvider
        .GetRequiredService<BloomFilter>();

    var productIds = await productService.GetAllProductIdsAsync();

    foreach (int productId in productIds)
    {
        bloomFilter.Add(productId.ToString());
    }

    var countingBloomFilter = scope.ServiceProvider
    .GetRequiredService<CountingBloomFilter>();

    foreach (int productId in productIds)
    {
        countingBloomFilter.Add(productId.ToString());
    }
    Console.WriteLine($"Bloom Filter initialized with {productIds.Count} product IDs.");

    Console.WriteLine($"Counting Bloom Filter initialized with {productIds.Count} product IDs.");
}

// --------------------------------------------------
// Negative Cache Value
// --------------------------------------------------
const string NotFoundCacheValue = "__NOT_FOUND__";

// --------------------------------------------------
// Cache Stampede Protection
// --------------------------------------------------
var productCacheLock = new SemaphoreSlim(1, 1);

// --------------------------------------------------
// Product API
// --------------------------------------------------
app.MapGet("/api/product/{id}", async (
    int id,
    RedisCacheService cache,
    ProductService productService) =>
{
    Console.WriteLine("call");
    string cacheKey = $"product:{id}";

    // --------------------------------------------------
    // 1. First Redis check
    // --------------------------------------------------
    string? cachedValue = await cache.GetStringAsync(cacheKey);

    if (cachedValue == NotFoundCacheValue)
    {
        Console.WriteLine("NEGATIVE CACHE HIT - PRODUCT NOT FOUND");
        return Results.NotFound();
    }

    Product? cachedProduct = null;

    if (cachedValue != null)
    {
        cachedProduct = JsonSerializer.Deserialize<Product>(cachedValue);
    }

    if (cachedProduct != null)
    {
        Console.WriteLine("CACHE HIT");
        return Results.Ok(cachedProduct);
    }

    // --------------------------------------------------
    // 2. Cache MISS
    // --------------------------------------------------
    Console.WriteLine("CACHE MISS");

    // --------------------------------------------------
    // 3. Acquire cache rebuild lock
    // --------------------------------------------------
    await productCacheLock.WaitAsync();

    try
    {
        // --------------------------------------------------
        // 4. Check Redis AGAIN
        // --------------------------------------------------
        string? cachedValueAfterLock = await cache.GetStringAsync(cacheKey);

        if (cachedValueAfterLock == NotFoundCacheValue)
        {
            Console.WriteLine("NEGATIVE CACHE HIT AFTER WAITING FOR LOCK");
            return Results.NotFound();
        }

        cachedProduct = null;

        if (cachedValueAfterLock != null)
        {
            cachedProduct = JsonSerializer.Deserialize<Product>(cachedValueAfterLock);
        }

        if (cachedProduct != null)
        {
            Console.WriteLine("CACHE HIT AFTER WAITING FOR LOCK");
            return Results.Ok(cachedProduct);
        }

        // --------------------------------------------------
        // 5. Get product from SQL Server
        // --------------------------------------------------
        Console.WriteLine("Getting product from SQL Server...");

        // Simulate a slow database
        //await Task.Delay(2000);

        Product? product = await productService.GetProductAsync(id);

        if (product == null)
        {
            // --------------------------------------------------
            // Product does not exist.
            // Store a short-lived negative cache entry.
            // --------------------------------------------------
            bool negativeCacheStored =
                await cache.SetStringAsync(cacheKey, NotFoundCacheValue, TimeSpan.FromSeconds(59));

            if (negativeCacheStored)
            {
                Console.WriteLine("Negative cache stored for 59 seconds.");
            }
            else
            {
                Console.WriteLine("Negative cache could not be stored.");
            }

            return Results.NotFound();
        }

        // --------------------------------------------------
        // 6. Store product in Redis
        // --------------------------------------------------
        int cacheTtlSeconds = Random.Shared.Next(240, 361);

        TimeSpan cacheExpiration = TimeSpan.FromSeconds(cacheTtlSeconds);

        Console.WriteLine($"Cache TTL: {cacheTtlSeconds} seconds.");

        // bool cacheStored = await cache.SetAsync(cacheKey, product, TimeSpan.FromMinutes(5));
        bool cacheStored = await cache.SetAsync(cacheKey, product, cacheExpiration);

        if (cacheStored)
        {
            Console.WriteLine("Product stored in Redis.");
        }
        else
        {
            Console.WriteLine("Product could not be stored in Redis.");
        }

        // --------------------------------------------------
        // 7. Return response
        // --------------------------------------------------
        return Results.Ok(product);
    }
    finally
    {
        // --------------------------------------------------
        // 8. Always release the lock
        // --------------------------------------------------
        productCacheLock.Release();
    }
});

app.MapPut("/api/product/{id}", async (int id, Product updatedProduct, RedisCacheService cache, ProductService productService) =>
{
    Console.WriteLine();
    Console.WriteLine("UPDATE PRODUCT");

    // --------------------------------------------------
    // Make sure URL ID matches body ID
    // --------------------------------------------------

    updatedProduct.Id = id;

    // --------------------------------------------------
    // 1. Update SQL Server
    // --------------------------------------------------

    Console.WriteLine("Updating product in SQL Server...");

    bool updated = await productService.UpdateProductAsync(updatedProduct);

    if (!updated)
    {
        return Results.NotFound();
    }

    // --------------------------------------------------
    // 2. Delete Redis cache
    // --------------------------------------------------

    string cacheKey = $"product:{id}";

    bool cacheRemoved =
    await cache.RemoveAsync(cacheKey);

    if (cacheRemoved)
    {
        Console.WriteLine("Redis cache deleted.");
    }
    else
    {
        Console.WriteLine("Redis cache could not be deleted.");
    }

    // --------------------------------------------------
    // 3. Return updated product
    // --------------------------------------------------

    return Results.Ok(updatedProduct);
});

// --------------------------------------------------
// Create Product API
// --------------------------------------------------
app.MapPost("/api/product", async (
    Product product,
    RedisCacheService cache,
    ProductService productService,
    BloomFilter bloomFilter,
    CountingBloomFilter countingBloomFilter,
    ProductChangePublisher publisher
    ) =>
{
    Console.WriteLine();
    Console.WriteLine("CREATE PRODUCT");

    // 1. Insert product into SQL Server
    bool inserted = await productService.InsertProductAsync(product);

    if (!inserted)
    {
        return Results.Conflict(new
        {
            Message = $"Product with ID {product.Id} already exists."
        });
    }

    Console.WriteLine("Product inserted into SQL Server.");

    bloomFilter.Add(product.Id.ToString());

    Console.WriteLine($"Bloom Filter updated with new product ID: {product.Id}");

    bool countingBloomFilterUpdated = countingBloomFilter.Add(product.Id.ToString());

    if (countingBloomFilterUpdated)
    {
        Console.WriteLine($"Counting Bloom Filter updated with new product ID: {product.Id}");
    }
    else
    {
        Console.WriteLine($"Product ID {product.Id} was already present in Counting Bloom Filter.");
    }

    // 2. Publish product-created event to Redis Pub/Sub.
    var changeMessage = new ProductChangeMessage
    {
        ProductId = product.Id,
        Action = "created"
    };

    await publisher.PublishAsync(changeMessage);

    // 3. Remove any existing cache entry.
    // This also removes a stale __NOT_FOUND__ entry.
    string cacheKey = $"product:{product.Id}";

    bool cacheRemoved = await cache.RemoveAsync(cacheKey);

    if (cacheRemoved)
    {
        Console.WriteLine("Redis cache entry deleted.");
    }
    else
    {
        Console.WriteLine("Redis cache entry was not deleted or did not exist.");
    }

    // 4. Return the created product
    return Results.Created(
        $"/api/product/{product.Id}",
        product
    );
});

// --------------------------------------------------
// Bloom Filter Test API
// --------------------------------------------------
app.MapGet("/api/bloom-test/{id}", (int id, BloomFilter bloomFilter) =>
{
    string productId = id.ToString();

    bool mightContain = bloomFilter.MightContain(productId);

    return Results.Ok(new
    {
        ProductId = id,
        MightContain = mightContain,
        Message = mightContain
            ? "Possibly present. Check Redis or SQL Server."
            : "Definitely absent from this filter."
    });
});

// var bloomFilter = app.Services.GetRequiredService<BloomFilter>();

// bloomFilter.Add("1001");
// bloomFilter.Add("1002");
// bloomFilter.Add("1003");
// bloomFilter.Add("1004");

//--------------------------------------------------
// Bloom Filter False Positive Rate Test
//--------------------------------------------------
app.MapGet("/api/bloom-test/false-positives", (BloomFilter bloomFilter) =>
{
    int totalTested = 100_000;
    int possiblePresent = 0;

    for (int i = 0; i < totalTested; i++)
    {
        string id = $"never-added-{i}";

        if (bloomFilter.MightContain(id))
        {
            possiblePresent++;
        }
    }

    return Results.Ok(new
    {
        TotalTested = totalTested,
        PossiblePresent = possiblePresent,
        DefinitelyAbsent = totalTested - possiblePresent,
        FalsePositiveRate =
            Math.Round(
                (double)possiblePresent / totalTested * 100,
                4)
    });
});


// --------------------------------------------------
// Delete Product API
// --------------------------------------------------
app.MapDelete("/api/product/{id}", async (
    int id,
    ProductService productService,
    RedisCacheService cache,
    CountingBloomFilter countingBloomFilter,
    ProductChangePublisher publisher) =>
{
    Console.WriteLine();
    Console.WriteLine("DELETE PRODUCT");

    // 1. Delete the product from SQL Server.
    bool deleted = await productService.DeleteProductAsync(id);

    if (!deleted)
    {
        return Results.NotFound(new
        {
            Message = $"Product with ID {id} was not found."
        });
    }

    Console.WriteLine($"Product {id} deleted from SQL Server.");

    // 2. Remove from local Counting Bloom Filter.
    bool removedFromCountingBloomFilter = countingBloomFilter.Remove(id.ToString());

    if (removedFromCountingBloomFilter)
    {
        Console.WriteLine($"Product {id} removed from Counting Bloom Filter.");
    }
    else
    {
        Console.WriteLine($"Product {id} was not found in Counting Bloom Filter.");
    }

    // 3. Publish product-deleted event.
    var changeMessage = new ProductChangeMessage
    {
        ProductId = id,
        Action = "deleted"
    };

    await publisher.PublishAsync(changeMessage);

    // 4. Remove product from Redis cache.
    string cacheKey = $"product:{id}";

    bool cacheRemoved = await cache.RemoveAsync(cacheKey);

    if (cacheRemoved)
    {
        Console.WriteLine("Redis cache entry deleted.");
    }
    else
    {
        Console.WriteLine("Redis cache entry was not deleted or did not exist.");
    }

    // 5. Standard Bloom Filter cannot remove individual items.
    Console.WriteLine($"Product {id} remains in the standard Bloom Filter.");

    return Results.Ok(new
    {
        ProductId = id,
        Message = "Product deleted successfully."
    });
});

//--------------------------------------------------
// Counting Bloom Filter Test API
// Temporary endpoint to demonstrate Counting Bloom Filter functionality.
//--------------------------------------------------

app.MapGet("/api/counting-bloom-test", (
    CountingBloomFilter filter) =>
{
    filter.Add("1001");
    filter.Add("1002");

    bool beforeRemove1001 = filter.MightContain("1001");

    bool firstRemoval = filter.Remove("1001");
    bool secondRemoval = filter.Remove("1001");

    bool invalidRemoval = filter.Remove("9999");

    return Results.Ok(new
    {
        BeforeRemove1001 = beforeRemove1001,
        FirstRemoval = firstRemoval,
        SecondRemoval = secondRemoval,
        InvalidRemoval = invalidRemoval,
        AfterRemove1001 = filter.MightContain("1001"),
        AfterRemove1002 = filter.MightContain("1002")
    });
});

//--------------------------------------------------
// Counting Bloom Filter Check API
//--------------------------------------------------
app.MapGet("/api/counting-bloom-check/{id}", (int id,
    CountingBloomFilter filter) =>
{
    bool mightContain = filter.MightContain(id.ToString());

    return Results.Ok(new
    {
        ProductId = id,
        MightContain = mightContain,
        Message = mightContain
            ? "Possibly present."
            : "Definitely absent from the filter."
    });
});

//--------------------------------------------------
// Counting Bloom Filter Rebuild API
//--------------------------------------------------
app.MapPost("/api/counting-bloom-rebuild", async (CountingBloomFilter countingBloomFilter,
    ProductService productService) =>
{
    Console.WriteLine();
    Console.WriteLine("REBUILD COUNTING BLOOM FILTER");

    // 1. Get the current Product IDs from SQL Server.
    var productIds = await productService.GetAllProductIdsAsync();

    // 2. Rebuild the Counting Bloom Filter.
    countingBloomFilter.Rebuild(productIds);

    Console.WriteLine($"Counting Bloom Filter rebuilt with {productIds.Count} product IDs.");

    return Results.Ok(new
    {
        Message = "Counting Bloom Filter rebuilt successfully.",
        ProductCount = productIds.Count
    });
});

app.MapPost("/api/counting-bloom-concurrent-test", async (
    CountingBloomFilter countingBloomFilter) =>
{
    const int startId = 7001;
    const int totalProducts = 20;

    Console.WriteLine();
    Console.WriteLine("CONCURRENT ADD TEST");

    // Add 20 different product IDs concurrently.
    var addTasks = Enumerable.Range(startId, totalProducts)
        .Select(id => Task.Run(() =>
            countingBloomFilter.Add(id.ToString())))
        .ToArray();

    bool[] addResults = await Task.WhenAll(addTasks);

    int successfulAdds = addResults.Count(x => x);

    Console.WriteLine($"Concurrent Add completed. Successful adds: {successfulAdds}");

    // Verify all 20 IDs.
    var verificationTasks = Enumerable.Range(startId, totalProducts)
        .Select(id => Task.Run(() =>
            countingBloomFilter.MightContain(id.ToString())))
        .ToArray();

    bool[] verificationResults = await Task.WhenAll(verificationTasks);

    int presentCount = verificationResults.Count(x => x);

    Console.WriteLine($"Verification completed. IDs detected: {presentCount}");

    return Results.Ok(new
    {
        totalTested = totalProducts,
        successfulAdds,
        detectedAfterAdd = presentCount
    });
});

app.MapPost("/api/counting-bloom-concurrent-remove-test", async (
    CountingBloomFilter countingBloomFilter) =>
{
    const int startId = 7001;
    const int totalProducts = 20;

    Console.WriteLine();
    Console.WriteLine("CONCURRENT REMOVE TEST");

    // Remove 20 product IDs concurrently.
    var removeTasks = Enumerable.Range(startId, totalProducts)
        .Select(id => Task.Run(() =>
            countingBloomFilter.Remove(id.ToString())))
        .ToArray();

    bool[] removeResults = await Task.WhenAll(removeTasks);

    int successfulRemoves = removeResults.Count(x => x);

    Console.WriteLine(
        $"Concurrent Remove completed. Successful removes: {successfulRemoves}");

    // Verify all 20 IDs.
    var verificationTasks = Enumerable.Range(startId, totalProducts)
        .Select(id => Task.Run(() =>
            countingBloomFilter.MightContain(id.ToString())))
        .ToArray();

    bool[] verificationResults = await Task.WhenAll(verificationTasks);

    int stillPresentCount = verificationResults.Count(x => x);

    Console.WriteLine(
        $"Verification completed. IDs still detected: {stillPresentCount}");

    return Results.Ok(new
    {
        totalTested = totalProducts,
        successfulRemoves,
        stillPresentAfterRemove = stillPresentCount
    });
});

app.MapPost("/api/counting-bloom-rebuild-test", async (
    CountingBloomFilter countingBloomFilter) =>
{
    Console.WriteLine();
    Console.WriteLine("CONCURRENT REBUILD TEST");

    var productIdSets = new[]
    {
        new[] { 8001, 8002, 8003, 8004, 8005 },
        new[] { 9001, 9002, 9003, 9004, 9005 },
        new[] { 10001, 10002, 10003, 10004, 10005 }
    };

    var rebuildTasks = productIdSets.Select(productIds =>
        Task.Run(() =>
        {
            countingBloomFilter.Rebuild(productIds);
            return productIds;
        })
    ).ToArray();

    var results = await Task.WhenAll(rebuildTasks);

    Console.WriteLine($"Concurrent rebuild operations completed: {results.Length}");

    return Results.Ok(new
    {
        rebuildOperations = results.Length,
        message = "Concurrent rebuild test completed successfully."
    });
});

app.MapPost("/api/pubsub-test/{productId:int}/{action}", async (
    int productId,
    string action,
    ProductChangePublisher publisher) =>
{
    var message = new ProductChangeMessage
    {
        ProductId = productId,
        Action = action
    };

    await publisher.PublishAsync(message);

    return Results.Ok(new
    {
        message = "Product change message published successfully.",
        productId,
        action
    });
});


//
// Redis Stream - Publish Test
//
app.MapPost("/api/stream-publish/{productId:int}/{action}",
    async (
        int productId,
        string action,
        RedisStreamPublisher publisher) =>
    {
        if (!action.Equals("created", StringComparison.OrdinalIgnoreCase)
            && !action.Equals("deleted", StringComparison.OrdinalIgnoreCase))
        {
            return Results.BadRequest(
                new { message = "Action must be created or deleted." });
        }

        var messageId = await publisher.PublishAsync(
            productId,
            action);

        return Results.Ok(new
        {
            ProductId = productId,
            Action = action,
            MessageId = messageId.ToString()
        });
    });

//
// Redis Stream - Process Test
//
app.MapPost("/api/stream-process/{consumerName}",
    async (
        string consumerName,
        RedisStreamConsumer consumer) =>
    {
        int processedCount =
            await consumer.ProcessMessagesAsync(consumerName);

        return Results.Ok(new
        {
            Consumer = consumerName,
            ProcessedCount = processedCount
        });
    });

//
// Redis Distributed Lock - Test
//
app.MapPost("/api/distributed-lock-test/{productId:int}",
    async (int productId, RedisDistributedLockService lockService) =>
    {
        string resource = $"product:{productId}";

        string? lockToken =
            await lockService.AcquireLockAsync(
                resource,
                TimeSpan.FromSeconds(15));

        if (lockToken == null)
        {
            return Results.Conflict(new
            {
                Message = "This product is already being processed.",
                ProductId = productId
            });
        }

        try
        {
            Console.WriteLine($"Lock acquired for Product {productId}");

            await Task.Delay(8000);

            return Results.Ok(new
            {
                Message = "Product processed successfully.",
                ProductId = productId
            });
        }
        finally
        {
            bool released =
                await lockService.ReleaseLockAsync(
                    resource,
                    lockToken);

            Console.WriteLine($"Lock release for Product {productId}: {released}");
        }
    });

//
// Redis Rate Limit Test
//
app.MapGet("/api/rate-limit-test/{clientId}",
    async (string clientId, RedisRateLimitService rateLimitService) =>
    {
        const int limit = 5;

        var result = await rateLimitService.CheckRateLimitAsync(
            clientId,
            limit,
            TimeSpan.FromMinutes(1));

        if (!result.Allowed)
        {
            return Results.Json(
                new
                {
                    Message = "Too many requests. Please try again later.",
                    ClientId = clientId,
                    RequestCount = result.Count,
                    Limit = limit
                },
                statusCode: StatusCodes.Status429TooManyRequests);
        }

        return Results.Ok(new
        {
            Message = "Request allowed.",
            ClientId = clientId,
            RequestCount = result.Count,
            Remaining = limit - result.Count
        });
    });

app.Run();