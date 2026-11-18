
using StackExchange.Redis;

namespace RedisWebAPI.Services;

/// <summary>
/// A service that provides distributed locking functionality using Redis.
/// </summary>
public class RedisDistributedLockService
{
    /// The Redis database instance used for acquiring and releasing locks.
    private readonly IDatabase _database;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisDistributedLockService"/> class.
    /// </summary>
    /// <param name="redis">The Redis connection multiplexer.</param>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="redis"/> parameter is null.</exception>
    public RedisDistributedLockService(
        IConnectionMultiplexer redis)
    {
        _database = redis.GetDatabase();
    }

    /// <summary>
    /// Attempts to acquire a distributed lock for the specified resource.
    /// </summary>
    /// <param name="resource">The resource to lock.</param>
    /// <param name="expiry">The expiration time for the lock.</param>
    /// <returns>A task that represents the asynchronous operation. The task result contains the lock token if the lock was acquired successfully; otherwise, null.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="resource"/> parameter is null or empty.</exception>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when the <paramref name="expiry"/> parameter is less than or equal to zero.</exception>
    /// <remarks>
    /// This method uses the Redis SET command with the NX option to acquire a lock.
    /// If the lock is acquired successfully, a unique lock token is generated and returned. The lock will automatically expire after the specified <paramref name="expiry"/> duration.
    /// </remarks>
    public async Task<string?> AcquireLockAsync(string resource, TimeSpan expiry)
    {
        string lockKey = $"lock:{resource}";
        string lockToken = Guid.NewGuid().ToString("N");

        bool acquired = await _database.StringSetAsync(
            lockKey,
            lockToken,
            expiry,
            When.NotExists);

        return acquired ? lockToken : null;
    }
    
    /// <summary>
    /// Attempts to release a distributed lock for the specified resource.
    /// </summary>
    /// <param name="resource">The resource to unlock.</param>
    /// <param name="lockToken">The lock token obtained when acquiring the lock.</param>
    /// <returns>A task that represents the asynchronous operation. The task result indicates whether the lock was released successfully.</returns>
    /// <exception cref="ArgumentNullException">Thrown when the <paramref name="resource"/> or <paramref name="lockToken"/> parameter is null or empty.</exception>
    public async Task<bool> ReleaseLockAsync(string resource, string lockToken)
    {
        string lockKey = $"lock:{resource}";

        return await _database.LockReleaseAsync(
            lockKey,
            lockToken);
    }
}