// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

using System.Text;

namespace EngineeredWood.Iceberg.Rest;

/// <summary>
/// The catalog's request paths, as Iceberg Java's <c>ResourcePaths</c> builds them: <c>v1/{prefix}/...</c>, each
/// namespace level and table name percent-encoded (RFC 3986, UTF-8) and the levels joined with the separator as the
/// configuration gives it (<c>%1F</c> by default).
/// </summary>
internal sealed class RestPaths(string? prefix, string separator)
{
    /// <summary>The separator a <c>parent</c> query parameter joins levels with: the configured one, decoded.</summary>
    public string DecodedSeparator { get; } = Uri.UnescapeDataString(separator);

    public const string Config = "v1/config";

    private string Root => string.IsNullOrEmpty(prefix) ? "v1" : "v1/" + prefix;

    public string Namespaces() => Root + "/namespaces";

    public string Namespace(Namespace ns) => Namespaces() + "/" + Encode(ns);

    public string NamespaceProperties(Namespace ns) => Namespace(ns) + "/properties";

    public string Tables(Namespace ns) => Namespace(ns) + "/tables";

    public string Table(TableIdentifier identifier) => Tables(identifier.Namespace) + "/" + Escape(identifier.Name);

    public string Register(Namespace ns) => Namespace(ns) + "/register";

    public string Rename() => Root + "/tables/rename";

    private string Encode(Namespace ns) => string.Join(separator, ns.Levels.Select(Escape));

    /// <summary>RFC 3986 percent-encoding: everything but <c>A-Z a-z 0-9 - . _ ~</c>, as UTF-8 bytes, with upper-case
    /// hex (Apache HttpCore's <c>PercentCodec.RFC3986</c>, which Java's client uses).</summary>
    public static string Escape(string value)
    {
        var text = new StringBuilder(value.Length);
        foreach (byte b in Encoding.UTF8.GetBytes(value))
        {
            char c = (char)b;
            if (c is >= 'A' and <= 'Z' or >= 'a' and <= 'z' or >= '0' and <= '9' or '-' or '.' or '_' or '~')
                text.Append(c);
            else
                text.Append('%').Append(b.ToString("X2", System.Globalization.CultureInfo.InvariantCulture));
        }
        return text.ToString();
    }
}
