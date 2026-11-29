// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using EngineeredWood.Expressions;
using EngineeredWood.Iceberg.Transforms;

namespace EngineeredWood.Iceberg;

/// <summary>
/// Base type for Iceberg partition and sort transforms. Transforms convert source column values
/// into derived values used for partitioning or sorting.
/// </summary>
/// <remarks>
/// Evaluation follows Iceberg Java, which wrote most tables in the wild, including where the spec is silent:
/// temporal transforms floor (1969-12-31 is year -1, month -1), a nanosecond timestamp buckets as its
/// microseconds, and <c>truncate</c> of an int or long wraps on overflow as Java's arithmetic does.
/// </remarks>
public abstract record Transform
{
    /// <summary>
    /// Whether this transform applies to a source of <paramref name="source"/>. An <see cref="UnknownTransform"/>
    /// applies to nothing this library can evaluate, and nor does a bucket or truncate whose width is not
    /// positive (which only the records' constructors, not <see cref="Bucket"/> or <see cref="Truncate"/>, make).
    /// </summary>
    public bool CanTransform(IcebergType source) => TransformFunctions.CanTransform(this, source);

    /// <summary>The type of this transform's values for a source of <paramref name="source"/>.</summary>
    /// <exception cref="ArgumentException">The transform does not apply to <paramref name="source"/>.</exception>
    /// <exception cref="NotSupportedException">This is an <see cref="UnknownTransform"/>.</exception>
    /// <exception cref="InvalidOperationException">This is a bucket whose number of buckets, or a truncate whose width, is not positive.</exception>
    public IcebergType ResultType(IcebergType source) => TransformFunctions.ResultType(this, source);

    /// <summary>
    /// This transform's value for <paramref name="value"/>, a value of <paramref name="source"/> held as
    /// <see cref="Values.IcebergLiterals"/> describes. A null value, and any value under <c>void</c>, gives null.
    /// The result is held the same way for <see cref="ResultType"/>.
    /// </summary>
    /// <exception cref="ArgumentException">The transform does not apply to <paramref name="source"/>, or
    /// <paramref name="value"/> is not a value of it.</exception>
    /// <exception cref="NotSupportedException">This is an <see cref="UnknownTransform"/>, or the result is outside
    /// what .NET's date types hold.</exception>
    /// <exception cref="InvalidOperationException">This is a bucket whose number of buckets, or a truncate whose width, is not positive.</exception>
    public LiteralValue Apply(IcebergType source, LiteralValue value) => TransformFunctions.Apply(this, source, value);

    /// <summary>The identity transform, which returns the source value unchanged.</summary>
    public static readonly Transform Identity = new IdentityTransform();

    /// <summary>Extracts the year from a date or timestamp.</summary>
    public static readonly Transform Year = new YearTransform();

    /// <summary>Extracts the year and month from a date or timestamp.</summary>
    public static readonly Transform Month = new MonthTransform();

    /// <summary>Extracts the date from a date or timestamp.</summary>
    public static readonly Transform Day = new DayTransform();

    /// <summary>Extracts the date and hour from a timestamp.</summary>
    public static readonly Transform Hour = new HourTransform();

    /// <summary>The void transform, which always produces null.</summary>
    public static readonly Transform Void = new VoidTransform();

    /// <summary>Creates a bucket transform that hashes values into the specified number of buckets.</summary>
    public static BucketTransform Bucket(int numBuckets) => numBuckets > 0
        ? new(numBuckets)
        : throw new ArgumentOutOfRangeException(nameof(numBuckets), numBuckets, "The number of buckets must be positive.");

    /// <summary>Creates a truncate transform that truncates values to the specified width.</summary>
    public static TruncateTransform Truncate(int width) => width > 0
        ? new(width)
        : throw new ArgumentOutOfRangeException(nameof(width), width, "The truncate width must be positive.");
}

/// <summary>Returns the source value unchanged.</summary>
public sealed record IdentityTransform : Transform;

/// <summary>Hashes values into a fixed number of buckets using a 32-bit Murmur3 hash.</summary>
/// <param name="NumBuckets">The number of hash buckets.</param>
public sealed record BucketTransform(int NumBuckets) : Transform;

/// <summary>Truncates values to a specified width (integers to multiples, strings to prefixes).</summary>
/// <param name="Width">The truncation width.</param>
public sealed record TruncateTransform(int Width) : Transform;

/// <summary>Extracts the year from a date or timestamp.</summary>
public sealed record YearTransform : Transform;

/// <summary>Extracts the year and month from a date or timestamp.</summary>
public sealed record MonthTransform : Transform;

/// <summary>Extracts the date from a date or timestamp.</summary>
public sealed record DayTransform : Transform;

/// <summary>Extracts the date and hour from a timestamp.</summary>
public sealed record HourTransform : Transform;

/// <summary>Always produces null, used to remove a partition field while preserving field IDs.</summary>
public sealed record VoidTransform : Transform;

/// <summary>
/// A transform this library does not know, kept by name so that metadata naming it round-trips. A v3 reader
/// must accept unknown transforms (including multi-argument ones, which have <c>source-ids</c>); such a field
/// cannot be evaluated, so it must not be used to filter.
/// </summary>
/// <param name="Name">The transform string exactly as the metadata spells it.</param>
public sealed record UnknownTransform(string Name) : Transform;
