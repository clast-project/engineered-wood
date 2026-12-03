// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

namespace EngineeredWood.Iceberg.Rest;

/// <summary>A credential a REST catalog vended in a load response's <c>storage-credentials</c>: storage properties
/// (such as <c>s3.access-key-id</c>) for the locations under <paramref name="Prefix"/>.</summary>
/// <param name="Prefix">The location prefix the credential is for.</param>
/// <param name="Config">The storage properties.</param>
public sealed record RestStorageCredential(string Prefix, IReadOnlyDictionary<string, string> Config);
