
using StackExchange.Redis;

namespace RedisWebAPI.Services;

/// <summary>
/// RedisRateLimitService provides rate limiting functionality using Redis.
/// </summary>
public class RedisRateLimitService
{
    /// <summary>
    /// The Redis database instance used for rate limiting.
    /// </summary>
    private readonly IDatabase _database;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisRateLimitService"/> class.
    /// </summary>
    /// <param name="redis">The Redis connection multiplexer.</param>
    public RedisRateLimitService(IConnectionMultiplexer redis)
    {
        _database = redis.GetDatabase();
    }

    /// <summary>
    /// Checks if the client has exceeded the rate limit.
    /// </summary>
    /// <param name="clientId">The unique identifier for the client.</param>
    /// <param name="limit">The maximum number of allowed requests within the specified time window
    /// </param>
    /// <param name="window">The time window for rate limiting.</param>
    /// <returns>A tuple indicating whether the request is allowed and the current count of requests.</returns>
    /// <remarks>
    /// This method uses a Lua script to atomically increment the request count and set an expiration
    /// for the key if it's the first request. The script ensures that the rate limiting logic is executed in a single operation, preventing race conditions.
    /// </remarks>
    public async Task<(bool Allowed, long Count)> CheckRateLimitAsync(
        string clientId,
        int limit,
        TimeSpan window)
    {
        string key = $"rate-limit:{clientId}";

        const string script = """
            local count = redis.call('INCR', KEYS[1])

            if count == 1 then
                redis.call('PEXPIRE', KEYS[1], ARGV[1])
            end

            return count
            """;

        var result = await _database.ScriptEvaluateAsync(
            script,
            new RedisKey[] { key },
            new RedisValue[] { (long)window.TotalMilliseconds });

        long count = (long)result;

        return (count <= limit, count);
    }
}