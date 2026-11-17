
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using RedisWebAPI.Models;
using StackExchange.Redis;

namespace RedisWebAPI.Services;

public class ProductChangeSubscriber
{
    // Dependencies
    // ISubscriber is used to subscribe to Redis Pub/Sub channels.
    private readonly ISubscriber _subscriber;
    // IConnectionMultiplexer is used to manage the Redis connection.
    private readonly IConnectionMultiplexer _redis;
    // CountingBloomFilter is used to manage the local Counting Bloom Filter.
    private readonly CountingBloomFilter _countingBloomFilter;
    // IServiceScopeFactory is used to create a scope for resolving scoped services.
    private readonly IServiceScopeFactory _scopeFactory;
    // Lock to prevent multiple simultaneous rebuild operations.
    private readonly SemaphoreSlim _rebuildLock = new(1, 1);
    // The name of the Redis Pub/Sub channel for product changes.
    private const string ChannelName = "product-changes";

    // Constructor
    // Initializes the ProductChangeSubscriber with the required dependencies.
    // <param name="redis">The Redis connection multiplexer.</param>
    // <param name="countingBloomFilter">The local Counting Bloom Filter.</param>
    // <param name="scopeFactory">The service scope factory for resolving scoped services.</param>
    // <exception cref="ArgumentNullException">Thrown if any of the dependencies are null.</exception>
    public ProductChangeSubscriber(
        IConnectionMultiplexer redis,
        CountingBloomFilter countingBloomFilter,
        IServiceScopeFactory scopeFactory)
    {
        _redis = redis;
        _subscriber = redis.GetSubscriber();
        _countingBloomFilter = countingBloomFilter;
        _scopeFactory = scopeFactory;
    }

    // Starts the subscriber to listen for product change messages from Redis Pub/Sub.
    // This method subscribes to the "product-changes" channel and processes incoming messages.
    public async Task StartAsync()
    {
        // Detect Redis connection restoration.
        _redis.ConnectionRestored += OnConnectionRestored;

        // Subscribe to product changes.
        await _subscriber.SubscribeAsync(RedisChannel.Literal(ChannelName), (channel, message) =>
            {
                try
                {
                    var productChange = JsonSerializer.Deserialize<ProductChangeMessage>(message.ToString());

                    if (productChange == null)
                    {
                        Console.WriteLine("Redis Pub/Sub received an invalid message.");

                        return;
                    }

                    if (productChange.Action.Equals("created", StringComparison.OrdinalIgnoreCase))
                    {
                        _countingBloomFilter.Add(productChange.ProductId.ToString());

                        Console.WriteLine($"Subscriber: Product {productChange.ProductId} added to local Counting Bloom Filter.");
                    }
                    else if (productChange.Action.Equals("deleted", StringComparison.OrdinalIgnoreCase))
                    {
                        _countingBloomFilter.Remove(productChange.ProductId.ToString());

                        Console.WriteLine($"Subscriber: Product {productChange.ProductId} removed from local Counting Bloom Filter.");
                    }
                    else
                    {
                        Console.WriteLine($"Subscriber: Unknown action '{productChange.Action}'.");
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"Subscriber error: {ex.Message}");
                }
            });

        Console.WriteLine($"Redis Pub/Sub subscribed to channel: {ChannelName}");
    }

    // Called when Redis reconnects after a connection failure.
    private async void OnConnectionRestored(object? sender, ConnectionFailedEventArgs args)
    {
        Console.WriteLine();
        Console.WriteLine("REDIS CONNECTION RESTORED");
        Console.WriteLine("Starting Counting Bloom Filter recovery...");

        try
        {
            // Prevent multiple simultaneous rebuild operations.
            await _rebuildLock.WaitAsync();

            try
            {
                // Create a scope because ProductService is scoped.
                using var scope = _scopeFactory.CreateScope();

                var productService = scope.ServiceProvider
                    .GetRequiredService<ProductService>();

                // Load current product IDs from SQL Server.
                var productIds =
                    await productService.GetAllProductIdsAsync();

                // Rebuild the local Counting Bloom Filter.
                _countingBloomFilter.Rebuild(productIds);

                Console.WriteLine($"Counting Bloom Filter recovered successfully. Product count: {productIds.Count}");
            }
            finally
            {
                _rebuildLock.Release();
            }
        }
        catch (Exception ex)
        {
            Console.WriteLine($"Counting Bloom Filter recovery failed: {ex.Message}");
        }
    }
}