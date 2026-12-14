// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg;

/// <summary>
/// Marks an exception after which a commit is known not to have been written, so the files the operation wrote for it
/// are referenced by nothing and may be deleted: Iceberg Java's <c>CleanableFailure</c>. A commit failure that does not
/// carry it (such as <see cref="CommitStateUnknownException"/>, or a cancellation or I/O error while the commit request
/// was out) may have been written, and its files are kept.
/// </summary>
public interface ICleanableFailure
{
}

/// <summary>Thrown when an operation references a namespace that does not exist in the catalog.</summary>
public class NoSuchNamespaceException : Exception, ICleanableFailure
{
    public Namespace Namespace { get; }

    public NoSuchNamespaceException(Namespace ns)
        : base($"Namespace does not exist: {ns}")
    {
        Namespace = ns;
    }
}

/// <summary>Thrown when attempting to create a namespace that already exists in the catalog.</summary>
public class NamespaceAlreadyExistsException : Exception
{
    public Namespace Namespace { get; }

    public NamespaceAlreadyExistsException(Namespace ns)
        : base($"Namespace already exists: {ns}")
    {
        Namespace = ns;
    }
}

/// <summary>Thrown when attempting to drop a namespace that still contains tables or child namespaces.</summary>
public class NamespaceNotEmptyException : Exception
{
    public Namespace Namespace { get; }

    public NamespaceNotEmptyException(Namespace ns)
        : base($"Namespace is not empty: {ns}")
    {
        Namespace = ns;
    }
}

/// <summary>Thrown when an operation references a table that does not exist in the catalog.</summary>
public class NoSuchTableException : Exception, ICleanableFailure
{
    public TableIdentifier Identifier { get; }

    public NoSuchTableException(TableIdentifier identifier)
        : base($"Table does not exist: {identifier}")
    {
        Identifier = identifier;
    }
}

/// <summary>Thrown when attempting to create a table that already exists in the catalog.</summary>
public class TableAlreadyExistsException : Exception
{
    public TableIdentifier Identifier { get; }

    public TableAlreadyExistsException(TableIdentifier identifier)
        : base($"Table already exists: {identifier}")
    {
        Identifier = identifier;
    }
}

/// <summary>
/// Thrown when a commit loses a race: the table changed after the metadata the commit was based on was
/// loaded, so the new metadata was not written. Nothing was committed. The commit can be retried by
/// reloading the table and applying the change again, which
/// <see cref="CatalogCommitExtensions.CommitWithRetryAsync"/> does.
/// </summary>
public class CommitFailedException : Exception, ICleanableFailure
{
    /// <summary>The table whose commit failed, or <see langword="null"/> when the failure was found without naming one
    /// (a <see cref="TableRequirement"/> that does not hold).</summary>
    public TableIdentifier? Identifier { get; }

    /// <summary>Creates the exception for <paramref name="identifier"/>.</summary>
    public CommitFailedException(TableIdentifier identifier, string message)
        : base($"Commit to {identifier} failed: {message}")
    {
        Identifier = identifier;
    }

    /// <summary>Creates the exception with <paramref name="message"/> as it is, for a failure not tied to a named
    /// table, as Iceberg Java's <c>CommitFailedException</c> is.</summary>
    public CommitFailedException(string message)
        : base(message)
    {
    }
}

/// <summary>
/// Thrown when a commit may or may not have been written: the catalog failed in a way that leaves its outcome
/// unknown, as a REST catalog does when the server answers a commit with a 5xx. Unlike
/// <see cref="CommitFailedException"/>, do not simply retry: if the commit was written, a retry writes its change
/// twice. Reload the table and check whether it holds the change first. Files the commit wrote are not deleted, since
/// the table may reference them.
/// </summary>
public class CommitStateUnknownException : Exception
{
    /// <summary>The table whose commit has an unknown outcome.</summary>
    public TableIdentifier Identifier { get; }

    /// <summary>Creates the exception for <paramref name="identifier"/>, caused by <paramref name="innerException"/>.</summary>
    public CommitStateUnknownException(TableIdentifier identifier, string message, Exception? innerException = null)
        : base($"Commit to {identifier} may or may not have been written: {message}. Reload the table and check " +
               "whether it holds the change before retrying it.", innerException)
    {
        Identifier = identifier;
    }
}

/// <summary>
/// Thrown when an operation cannot be applied to the table as it now stands, for example an overwrite that
/// deletes a file the table no longer contains. Unlike <see cref="CommitFailedException"/>, retrying against
/// newer metadata does not help: the change itself conflicts with the table.
/// </summary>
public class CommitValidationException : Exception, ICleanableFailure
{
    /// <summary>Creates the exception with the given message.</summary>
    public CommitValidationException(string message)
        : base(message)
    {
    }

    /// <summary>Creates the exception with the given message and the exception that caused it.</summary>
    public CommitValidationException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
