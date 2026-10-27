
using System.Security.Cryptography;
using System.Text;
using System.Collections.Generic;

namespace RedisWebAPI.Services;

public sealed class CountingBloomFilter
{
    //--------------------------------------------------
    // Fields
    //--------------------------------------------------

    // The array of counters for the Counting Bloom Filter.
    private readonly int[] _counters;

    // The number of counters in the Counting Bloom Filter.
    private readonly int _counterCount;

    // The number of hash functions to use for the Counting Bloom Filter.
    private readonly int _hashCount;

    // This HashSet is used to track added values for testing purposes.
    private readonly HashSet<string> _addedValues = new();

    // This lock object is used to synchronize access to the Counting Bloom Filter.
    private readonly object _lock = new();

    //--------------------------------------------------
    // Constructor
    //--------------------------------------------------
    public CountingBloomFilter(int counterCount = 1024, int hashCount = 4)
    {
        if (counterCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(counterCount));

        if (hashCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(hashCount));

        _counterCount = counterCount;
        _hashCount = hashCount;
        _counters = new int[counterCount];
    }

    //--------------------------------------------------
    // Public Methods
    //--------------------------------------------------

    // Adds an item to the Counting Bloom Filter.
    // If the item is already present, it will not be added again.    
    public bool Add(string value)
    {
        ArgumentNullException.ThrowIfNull(value);

        lock (_lock)
        {
            // Prevent adding the same value more than once.
            if (!_addedValues.Add(value))
                return false;

            foreach (int index in GetIndexes(value))
            {
                _counters[index]++;
            }

            return true;
        }
    }

    // Checks if an item might be in the Counting Bloom Filter.
    // Returns true if the item might be present, false if it is definitely not present.
    // Note: This method may return false positives, meaning it may indicate that an item is present when it is not.
    // However, it will never return false negatives, meaning it will never indicate that an item is not present when it actually is.
    // This is a characteristic of Bloom Filters, including Counting Bloom Filters.
    // The false positive rate can be controlled by adjusting the number of counters and hash functions used in the filter.
    public bool MightContain(string value)
    {
        ArgumentNullException.ThrowIfNull(value);

        lock (_lock)
        {
            foreach (int index in GetIndexes(value))
            {
                if (_counters[index] <= 0)
                    return false;
            }
            return true;
        }
    }

    // Removes an item from the Counting Bloom Filter.
    // Note: This method is not part of a standard Bloom Filter and is provided for testing purposes.
    // It decrements the counters for the specified value, but it does not guarantee that the value is completely removed.
    // Use this method with caution, as it may lead to false negatives if the value was added multiple times.
    // Returns true if the value was removed, false if it was not present.
    public bool Remove(string value)
    {
        ArgumentNullException.ThrowIfNull(value);

        lock (_lock)
        {
            if (!_addedValues.Remove(value))
                return false;

            foreach (int index in GetIndexes(value))
            {
                if (_counters[index] > 0)
                {
                    _counters[index]--;
                }
            }

            return true;
        }
    }

    //--------------------------------------------------
    // Private Methods
    // Generates the indexes for the specified value using double hashing.
    // This method is used internally by the Add, MightContain, and Remove methods to determine which counters to increment, check, or decrement.
    //--------------------------------------------------
    private IEnumerable<int> GetIndexes(string value)
    {
        byte[] hash = SHA256.HashData(
            Encoding.UTF8.GetBytes(value));

        ulong hash1 = BitConverter.ToUInt64(hash, 0);
        ulong hash2 = BitConverter.ToUInt64(hash, 8) | 1UL;

        for (int i = 0; i < _hashCount; i++)
        {
            ulong combinedHash = unchecked(
                hash1 + (ulong)i * hash2);

            yield return (int)(
                combinedHash % (ulong)_counterCount);
        }
    }

    //--------------------------------------------------
    // Clears the Counting Bloom Filter by resetting all counters to zero.
    //--------------------------------------------------
    public void Clear()
    {
        lock (_lock)
        {
            Array.Clear(_counters, 0, _counters.Length);
            _addedValues.Clear();
        }
    }

    //--------------------------------------------------
    // Rebuilds the Counting Bloom Filter with a new set of product IDs.
    //--------------------------------------------------
    public void Rebuild(IEnumerable<int> productIds)
    {
        ArgumentNullException.ThrowIfNull(productIds);

        lock (_lock)
        {
            Array.Clear(_counters, 0, _counters.Length);
            _addedValues.Clear();

            foreach (int productId in productIds)
            {
                string value = productId.ToString();

                if (!_addedValues.Add(value))
                    continue;

                foreach (int index in GetIndexes(value))
                {
                    _counters[index]++;
                }
            }
        }
    }
}
