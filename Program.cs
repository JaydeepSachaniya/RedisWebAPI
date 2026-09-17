using RedisWebAPI.Models;
using RedisWebAPI.Services;
using StackExchange.Redis;

var builder = WebApplication.CreateBuilder(args);

// --------------------------------------------------
// Redis Configuration
// --------------------------------------------------
string? redisConnection = builder.Configuration.GetConnectionString("Redis");

builder.Services.AddSingleton<IConnectionMultiplexer>(
    ConnectionMultiplexer.Connect(redisConnection!));

builder.Services.AddSingleton<RedisCacheService>();
builder.Services.AddScoped<ProductService>();

// --------------------------------------------------
// Build Application
// --------------------------------------------------
var app = builder.Build();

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
    // 1. Check Redis
    // --------------------------------------------------
    Product? cachedProduct = await cache.GetAsync<Product>(cacheKey);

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
    // Console.WriteLine("Getting product from SQL Server...");

    // await Task.Delay(1000);

    // var product = new Product
    // {
    //     Id = id,
    //     Name = "Product A",
    //     Price = 250,
    //     IsActive = true
    // };
    Console.WriteLine("Getting product from SQL Server...");

    Product? product = await productService.GetProductAsync(id);

    if (product == null)
    {
        return Results.NotFound();
    }
    // --------------------------------------------------
    // 4. Store in Redis
    // --------------------------------------------------
    await cache.SetAsync(cacheKey, product, TimeSpan.FromMinutes(5));

    Console.WriteLine("Product stored in Redis.");

    // --------------------------------------------------
    // 5. Return response
    // --------------------------------------------------
    return Results.Ok(product);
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

    await cache.RemoveAsync(cacheKey);

    Console.WriteLine("Redis cache deleted.");

    // --------------------------------------------------
    // 3. Return updated product
    // --------------------------------------------------

    return Results.Ok(updatedProduct);
});

app.Run();