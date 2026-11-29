// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Buffers.Binary;

namespace EngineeredWood.Hashing;

/// <summary>
/// MurmurHash3's 32-bit x86 variant (Austin Appleby's <c>MurmurHash3_x86_32</c>), as Guava's
/// <c>Hashing.murmur3_32_fixed</c> computes it. Iceberg's bucket transform hashes with it, seed 0.
/// </summary>
internal static class Murmur3X86_32
{
    private const uint C1 = 0xCC9E2D51;
    private const uint C2 = 0x1B873593;

    /// <summary>The hash of <paramref name="data"/>.</summary>
    public static int Hash(ReadOnlySpan<byte> data, uint seed = 0)
    {
        uint h = seed;
        int blocks = data.Length / 4;
        for (int i = 0; i < blocks; i++)
            h = MixH(h, MixK(BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(4 * i, 4))));

        uint k = 0;
        int tail = blocks * 4;
        switch (data.Length & 3)
        {
            case 3:
                k ^= (uint)data[tail + 2] << 16;
                goto case 2;
            case 2:
                k ^= (uint)data[tail + 1] << 8;
                goto case 1;
            case 1:
                k ^= data[tail];
                h ^= MixK(k);
                break;
        }

        return (int)Finalize(h ^ (uint)data.Length);
    }

    /// <summary>The hash of <paramref name="value"/>'s eight little-endian bytes.</summary>
    public static int HashLong(long value)
    {
        Span<byte> bytes = stackalloc byte[8];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, value);
        return Hash(bytes);
    }

    private static uint MixK(uint k)
    {
        k *= C1;
        k = RotateLeft(k, 15);
        return k * C2;
    }

    private static uint MixH(uint h, uint k)
    {
        h ^= k;
        h = RotateLeft(h, 13);
        return (h * 5) + 0xE6546B64;
    }

    private static uint Finalize(uint h)
    {
        h ^= h >> 16;
        h *= 0x85EBCA6B;
        h ^= h >> 13;
        h *= 0xC2B2AE35;
        h ^= h >> 16;
        return h;
    }

    private static uint RotateLeft(uint value, int count) => (value << count) | (value >> (32 - count));
}
