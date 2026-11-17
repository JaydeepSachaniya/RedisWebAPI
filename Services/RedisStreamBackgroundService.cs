
using StackExchange.Redis;

namespace RedisWebAPI.Services;

/// <summary>
/// Background service for consuming Redis Stream messages related to product changes.
/// </summary>
/// <remarks>
/// This service runs in the background and continuously processes messages from the Redis Stream, updating the Counting Bloom Filter accordingly.
/// </remarks>
public class RedisStreamBackgroundService : BackgroundService
{
    // The Redis Stream consumer service used for processing product change events.
    private readonly RedisStreamConsumer _consumer;
    private readonly ILogger<RedisStreamBackgroundService> _logger;

    /// Initializes a new instance of the RedisStreamBackgroundService class with the specified Redis Stream consumer and logger.
    /// <param name="consumer">The Redis Stream consumer service.</param>
    /// <param name="logger">The logger for logging background service events.</param>
    /// <remarks>
    /// This constructor sets up the Redis Stream consumer and logger for the background service.
    /// </remarks>
    public RedisStreamBackgroundService(
        RedisStreamConsumer consumer,
        ILogger<RedisStreamBackgroundService> logger)
    {
        _consumer = consumer;
        _logger = logger;
    }

    /// Executes the background service, continuously processing messages from the Redis Stream.
    /// <param name="stoppingToken">A cancellation token that can be used to stop the background service.</param>
    /// <remarks>
    /// This method runs in a loop, processing messages from the Redis Stream and logging the results. It handles exceptions and respects cancellation requests.
    /// </remarks>
    protected override async Task ExecuteAsync(
        CancellationToken stoppingToken)
    {
        string consumerName =
            $"worker-{Environment.MachineName}-{Guid.NewGuid():N}";

        _logger.LogInformation(
            "Redis Stream background consumer started: {Consumer}",
            consumerName);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                int processedCount =
                    await _consumer.ProcessMessagesAsync(consumerName);

                if (processedCount > 0)
                {
                    _logger.LogInformation(
                        "Processed {Count} Redis Stream messages.",
                        processedCount);
                }

                await Task.Delay(
                    TimeSpan.FromSeconds(2),
                    stoppingToken);
            }
            catch (OperationCanceledException)
                when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Redis Stream background processing failed.");

                await Task.Delay(
                    TimeSpan.FromSeconds(5),
                    stoppingToken);
            }
        }
    }
}
