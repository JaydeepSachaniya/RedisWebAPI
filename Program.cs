using System.Text.Json;
using RedisWebAPI.Models;
using RedisWebAPI.Services;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// --------------------------------------------------
// Redis Configuration
// --------------------------------------------------
string? redisConnection = builder.Configuration.GetConnectionString("Redis");

builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect(redisConnection + ",abortConnect=false"));

builder.Services.AddSingleton<RedisCacheService>();
builder.Services.AddScoped<ProductService>();

// --------------------------------------------------
// Build Application
// --------------------------------------------------
var app = builder.Build();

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
                Console.WriteLine("Negative cache stored for 30 seconds.");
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
app.MapPost("/api/product", async (Product product, RedisCacheService cache,
    ProductService productService) =>
{
    Console.WriteLine();
    Console.WriteLine("CREATE PRODUCT");

    // 1. Insert product into SQL Server
    bool inserted = await productService.InsertProductAsync(product);

    if (!inserted)
    {
        return Results.Problem(
            "Product could not be created.",
            statusCode: StatusCodes.Status500InternalServerError
        );
    }

    Console.WriteLine("Product inserted into SQL Server.");

    // 2. Remove any existing cache entry.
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

    // 3. Return the created product
    return Results.Created(
        $"/api/product/{product.Id}",
        product
    );
});

app.Run();