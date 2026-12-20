// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Puffin;

/// <summary>How <see cref="PuffinWriter"/> stores a blob's bytes.</summary>
public enum PuffinCompressionCodec
{
    /// <summary>Uncompressed: the footer names no codec.</summary>
    None,

    /// <summary>One zstd frame (<c>zstd</c> in the footer), as Iceberg Java stores a table-statistics blob.</summary>
    Zstd,
}
