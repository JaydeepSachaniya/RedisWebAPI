using System.Text.Json;
using StackExchange.Redis;
using RedisWebAPI.Models;

namespace RedisWebAPI.Services;

public class ProductChangePublisher
{
    private readonly ISubscriber _subscriber;

    private const string ChannelName = "product-changes";

    public ProductChangePublisher(IConnectionMultiplexer redis)
    {
        _subscriber = redis.GetSubscriber();
    }

    public async Task PublishAsync(ProductChangeMessage message)
    {
        string jsonMessage = JsonSerializer.Serialize(message);

        await _subscriber.PublishAsync(
            RedisChannel.Literal(ChannelName),
            jsonMessage);

        Console.WriteLine($"Redis Pub/Sub message published: {jsonMessage}");
    }
}