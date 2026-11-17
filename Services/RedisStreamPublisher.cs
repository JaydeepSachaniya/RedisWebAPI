
using StackExchange.Redis;

namespace RedisWebAPI.Services;

/// <summary>
/// Redis Stream publisher service for publishing product change events.
/// </summary>
/// <remarks>
/// This service uses Redis Streams to publish messages related to product changes.
/// </remarks>
public class RedisStreamPublisher
{
    // The Redis database instance used for publishing messages.
    private readonly IDatabase _database;

    // The name of the Redis Stream used for publishing product change events.
    private const string StreamName = "product-changes-stream";

    // Initializes a new instance of the RedisStreamPublisher class with the specified Redis connection multiplexer.
    public RedisStreamPublisher(IConnectionMultiplexer redis)
    {
        _database = redis.GetDatabase();
    }

    // Publishes a product change event to the Redis Stream.
    public async Task<RedisValue> PublishAsync(int productId, string action)
    {
        var messageId = await _database.StreamAddAsync(
            StreamName,
            new NameValueEntry[]
            {
                new("ProductId", productId.ToString()),
                new("Action", action)
            });

        Console.WriteLine(
            $"Redis Stream message published. " +
            $"ProductId: {productId}, " +
            $"Action: {action}, " +
            $"MessageId: {messageId}");

        return messageId;
    }
}
