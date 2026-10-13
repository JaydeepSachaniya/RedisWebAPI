
using System.Security.Cryptography;
using System.Text;

namespace RedisWebAPI.Services;

public sealed class BloomFilter
{
    private readonly byte[] _bits;
    private readonly int _bitCount;
    private readonly int _hashCount;

    public BloomFilter(int bitCount = 1024, int hashCount = 4)
    {
        if (bitCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(bitCount));

        if (hashCount <= 0)
            throw new ArgumentOutOfRangeException(nameof(hashCount));

        _bitCount = bitCount;
        _hashCount = hashCount;
        _bits = new byte[(bitCount + 7) / 8];
    }

    public void Add(string value)
    {
        foreach (int index in GetIndexes(value))
        {
            int byteIndex = index / 8;
            int bitPosition = index % 8;

            _bits[byteIndex] |= (byte)(1 << bitPosition);
        }
    }

    public bool MightContain(string value)
    {
        foreach (int index in GetIndexes(value))
        {
            int byteIndex = index / 8;
            int bitPosition = index % 8;

            if ((_bits[byteIndex] & (1 << bitPosition)) == 0)
                return false;
        }

        return true;
    }

    private IEnumerable<int> GetIndexes(string value)
    {
        byte[] hash = SHA256.HashData(
            Encoding.UTF8.GetBytes(value));

        ulong hash1 = BitConverter.ToUInt64(hash, 0);
        ulong hash2 = BitConverter.ToUInt64(hash, 8) | 1UL;

        for (int i = 0; i < _hashCount; i++)
        {
            ulong combinedHash = unchecked(
                hash1 + (ulong)i * hash2
            );

            yield return (int)(combinedHash % (ulong)_bitCount);
        }
    }
}
