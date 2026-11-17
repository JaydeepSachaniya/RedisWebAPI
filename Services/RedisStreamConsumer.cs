
using StackExchange.Redis;

namespace RedisWebAPI.Services;

/// <summary>
/// Redis Stream consumer service for processing product change events.
/// </summary>
/// <remarks>
/// This service uses Redis Streams to consume messages related to product changes and updates a Counting Bloom Filter accordingly.
/// </remarks>
public class RedisStreamConsumer
{
    // The Redis database instance used for consuming messages.
    private readonly IDatabase _database;

    // The Counting Bloom Filter used for tracking product existence.
    private readonly CountingBloomFilter _countingBloomFilter;

    // The name of the Redis Stream used for consuming product change events.
    private const string StreamName = "product-changes-stream";
    private const string GroupName = "api-product-workers";

    // Initializes a new instance of the RedisStreamConsumer class with the specified Redis connection multiplexer and Counting Bloom Filter.
    /// <param name="redis">The Redis connection multiplexer.</param>
    /// <param name="countingBloomFilter">The Counting Bloom Filter for tracking product existence.</param>
    /// <remarks>
    /// This constructor sets up the Redis database instance and the Counting Bloom Filter for processing product change events.
    /// </remarks>
    public RedisStreamConsumer(
        IConnectionMultiplexer redis,
        CountingBloomFilter countingBloomFilter)
    {
        _database = redis.GetDatabase();
        _countingBloomFilter = countingBloomFilter;
    }

    /// Initializes the Redis Stream consumer group and ensures the stream exists.
    /// <remarks>
    /// This method checks if the Redis Stream exists and creates it if necessary. It also attempts to create a consumer group for processing messages.
    /// </remarks>
    public async Task InitializeAsync()
    {
        if (!await _database.KeyExistsAsync(StreamName))
        {
            await _database.StreamAddAsync(
                StreamName,
                new NameValueEntry[]
                {
                    new("Type", "initialization")
                });
        }

        try
        {
            await _database.StreamCreateConsumerGroupAsync(
                StreamName,
                GroupName,
                "0-0");
        }
        catch (RedisServerException ex)
            when (ex.Message.Contains("BUSYGROUP"))
        {
            // Consumer group already exists.
        }

        Console.WriteLine(
            $"Redis Stream consumer group ready: {GroupName}");
    }

    /// Processes messages from the Redis Stream.
    /// <param name="consumerName">The name of the consumer.</param>
    /// <returns>The number of messages processed.</returns>
    /// <remarks>
    /// This method reads messages from the Redis Stream and updates the Counting Bloom Filter based on the actions specified in each message.
    /// </remarks>
    public async Task<int> ProcessMessagesAsync(
        string consumerName)
    {
        var messages = await _database.StreamReadGroupAsync(
            StreamName,
            GroupName,
            consumerName,
            ">",
            count: 10);

        int processedCount = 0;

        foreach (var message in messages)
        {
            string? productIdText = null;
            string? action = null;

            foreach (var field in message.Values)
            {
                if (field.Name == "ProductId")
                    productIdText = field.Value.ToString();

                if (field.Name == "Action")
                    action = field.Value.ToString();
            }

            if (!int.TryParse(productIdText, out int productId) ||
                string.IsNullOrWhiteSpace(action))
            {
                Console.WriteLine(
                    $"Skipping invalid message: {message.Id}");

                // Leave invalid messages pending for investigation.
                continue;
            }

            if (action.Equals(
                "created",
                StringComparison.OrdinalIgnoreCase))
            {
                _countingBloomFilter.Add(productId.ToString());
            }
            else if (action.Equals(
                "deleted",
                StringComparison.OrdinalIgnoreCase))
            {
                _countingBloomFilter.Remove(productId.ToString());
            }
            else
            {
                Console.WriteLine(
                    $"Unknown action: {action}");
                continue;
            }

            await _database.StreamAcknowledgeAsync(
                StreamName,
                GroupName,
                message.Id);

            processedCount++;

            Console.WriteLine(
                $"Stream message processed: " +
                $"ProductId={productId}, " +
                $"Action={action}, " +
                $"MessageId={message.Id}");
        }

        return processedCount;
    }
}