using System.Text.Json;
using StackExchange.Redis;

namespace RedisWebAPI.Services;

public class RedisCacheService
{
    private readonly IDatabase _database;

    public RedisCacheService(IConnectionMultiplexer redis)
    {
        _database = redis.GetDatabase();
    }

    public async Task<T?> GetAsync<T>(string key)
    {
        try
        {
            RedisValue value = await _database.StringGetAsync(key);

            if (!value.HasValue)
            {
                return default;
            }

            return JsonSerializer.Deserialize<T>(value.ToString());
        }
        catch (RedisConnectionException ex)
        {
            Console.WriteLine($"Redis unavailable while reading key '{key}': {ex.Message}");
            return default;
        }
    }

    public async Task<bool> SetAsync<T>(string key, T value, TimeSpan expiration)
    {
        try
        {
            string json = JsonSerializer.Serialize(value);

            await _database.StringSetAsync(key, json, expiration);

            return true;
        }
        catch (RedisConnectionException ex)
        {
            Console.WriteLine($"Redis unavailable while writing key '{key}': {ex.Message}");

            return false;
        }
    }

    public async Task<bool> RemoveAsync(string key)
    {
        try
        {
            return await _database.KeyDeleteAsync(key);
        }
        catch (RedisConnectionException ex)
        {
            Console.WriteLine($"Redis unavailable while deleting key '{key}': {ex.Message}");

            return false;
        }
    }

    public async Task<string?> GetStringAsync(string key)
    {
        try
        {
            RedisValue value =
                await _database.StringGetAsync(key);

            if (!value.HasValue)
            {
                return null;
            }

            return value.ToString();
        }
        catch (RedisConnectionException ex)
        {
            Console.WriteLine(
                $"Redis unavailable while reading key '{key}': {ex.Message}");

            return null;
        }
    }

    public async Task<bool> SetStringAsync(string key, string value, TimeSpan expiration)
    {
        try
        {
            return await _database.StringSetAsync(key, value, expiration);
        }
        catch (RedisConnectionException ex)
        {
            Console.WriteLine($"Redis unavailable while writing key '{key}': {ex.Message}");
            return false;
        }
    }
}