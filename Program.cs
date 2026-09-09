using RedisWebAPI.Models;
using RedisWebAPI.Services;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);


// --------------------------------------------------
// Redis Configuration
// --------------------------------------------------

string? redisConnection =
    builder.Configuration.GetConnectionString("Redis");

builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect(redisConnection!));

builder.Services.AddSingleton<RedisCacheService>();


// --------------------------------------------------
// Build Application
// --------------------------------------------------

var app = builder.Build();


// --------------------------------------------------
// Product API
// --------------------------------------------------

app.MapGet("/api/product/{id}", async (
    int id,
    RedisCacheService cache) =>
{
    string cacheKey = $"product:{id}";


    // --------------------------------------------------
    // 1. Check Redis
    // --------------------------------------------------

    Product? cachedProduct =
        await cache.GetAsync<Product>(cacheKey);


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
    // 3. Simulate SQL Server
    // --------------------------------------------------

    Console.WriteLine(
        "Getting product from SQL Server...");

    await Task.Delay(1000);


    var product = new Product
    {
        Id = id,
        Name = "Product A",
        Price = 250,
        IsActive = true
    };


    // --------------------------------------------------
    // 4. Store in Redis
    // --------------------------------------------------

    await cache.SetAsync(
        cacheKey,
        product,
        TimeSpan.FromMinutes(5));


    Console.WriteLine(
        "Product stored in Redis.");


    // --------------------------------------------------
    // 5. Return response
    // --------------------------------------------------

    return Results.Ok(product);
});


app.Run();