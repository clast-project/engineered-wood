// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Rest;

/// <summary>
/// An error response from a REST catalog that no more specific exception describes: Iceberg Java's
/// <c>RESTException</c> ("Unable to process (code: ..., type: ...): ..."), and the base of the other REST errors.
/// </summary>
public class RestCatalogException : Exception
{
    /// <summary>The HTTP status code.</summary>
    public int StatusCode { get; }

    /// <summary>The error's <c>type</c> as the server gave it (an Iceberg Java exception name, usually), or
    /// <see langword="null"/>.</summary>
    public string? ErrorType { get; }

    /// <summary>The error's <c>message</c> as the server gave it.</summary>
    public string ServerMessage { get; }

    /// <summary>Creates the exception with <paramref name="message"/> as it is.</summary>
    public RestCatalogException(string message, int statusCode, string? errorType, string serverMessage)
        : base(message)
    {
        StatusCode = statusCode;
        ErrorType = errorType;
        ServerMessage = serverMessage;
    }
}

/// <summary>A <c>400</c>: the server could not take the request ("Malformed request: ...").</summary>
public sealed class RestBadRequestException(int statusCode, string? errorType, string serverMessage)
    : RestCatalogException($"Malformed request: {serverMessage}", statusCode, errorType, serverMessage), ICleanableFailure;

/// <summary>
/// A <c>400</c> whose error type is <c>IllegalArgumentException</c>: the server refused an argument, as Iceberg Java's
/// client throws <c>IllegalArgumentException</c> for it. It is an <see cref="ArgumentException"/>, so it is caught as
/// one, and a known failure: a commit it answers was not written.
/// </summary>
public sealed class RestIllegalArgumentException(int statusCode, string? errorType, string serverMessage)
    : ArgumentException(serverMessage), ICleanableFailure
{
    /// <summary>The HTTP status code.</summary>
    public int StatusCode { get; } = statusCode;

    /// <summary>The error's <c>type</c> as the server gave it.</summary>
    public string? ErrorType { get; } = errorType;
}

/// <summary>A <c>401</c>: the request was not authenticated ("Not authorized: ..."). It is not retried.</summary>
public sealed class RestNotAuthorizedException(int statusCode, string? errorType, string serverMessage)
    : RestCatalogException($"Not authorized: {serverMessage}", statusCode, errorType, serverMessage), ICleanableFailure;

/// <summary>A <c>403</c>: the request was authenticated but not allowed ("Forbidden: ...").</summary>
public sealed class RestForbiddenException(int statusCode, string? errorType, string serverMessage)
    : RestCatalogException($"Forbidden: {serverMessage}", statusCode, errorType, serverMessage), ICleanableFailure;

/// <summary>A <c>500</c> outside a commit ("Server error: ...").</summary>
public sealed class RestServiceFailureException(int statusCode, string? errorType, string serverMessage)
    : RestCatalogException($"Server error: {errorType}: {serverMessage}", statusCode, errorType, serverMessage);

/// <summary>A <c>503</c> outside a commit ("Service unavailable: ...").</summary>
public sealed class RestServiceUnavailableException(int statusCode, string? errorType, string serverMessage)
    : RestCatalogException($"Service unavailable: {serverMessage}", statusCode, errorType, serverMessage), ICleanableFailure;
