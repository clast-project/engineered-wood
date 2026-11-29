// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;
using EngineeredWood.Hashing;

namespace EngineeredWood.Core.Tests.Hashing;

/// <summary>
/// murmur3_x86_32 against Iceberg's Appendix B, whose bucket hashes are this function with seed 0. The Iceberg
/// suite checks it further against Java's bucket transform (TestData/transforms), over every tail length.
/// </summary>
public class Murmur3X86_32Tests
{
    [Fact]
    public void EmptyInput()
    {
        Assert.Equal(0, Murmur3X86_32.Hash([]));
        Assert.Equal(0x514E28B7, Murmur3X86_32.Hash([], seed: 1));
        Assert.Equal(unchecked((int)0x81F16F39), Murmur3X86_32.Hash([], seed: 0xFFFFFFFF));
    }

    [Fact]
    public void AppendixB()
    {
        Assert.Equal(2017239379, Murmur3X86_32.HashLong(34));
        Assert.Equal(1210000089, Murmur3X86_32.Hash(Encoding.UTF8.GetBytes("iceberg"))); // a 3-byte tail
        Assert.Equal(-188683207, Murmur3X86_32.Hash([0, 1, 2, 3]));                      // no tail
    }
}
