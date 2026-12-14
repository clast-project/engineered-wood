// Copyright (c) clast-project. All rights reserved.
// Licensed under the Apache License, Version 2.0. See LICENSE in the project root for license information.

// Modern .NET only: on .NET Framework the AWS SDK sends through HttpWebRequest and takes no HttpClient to fake.
#if !NETFRAMEWORK

using System.Collections.Concurrent;
using System.Net;
using System.Text;
using Amazon.Runtime;
using Amazon.S3;
using Azure.Core.Pipeline;
using Azure.Storage.Blobs;
using EngineeredWood.IO;
using EngineeredWood.IO.Aws;
using EngineeredWood.IO.Azure;
using EngineeredWood.IO.Gcs;
using Google.Apis.Http;
using Google.Cloud.Storage.V1;

namespace EngineeredWood.Tests.IO;

/// <summary>
/// What each cloud <see cref="ITableFileSystem.TryWriteAllBytesAsync"/> reports when its create-if-absent request
/// LANDS and the reply is then lost (#1178), measured against each vendor's real SDK client over a fake transport.
/// The SDKs keep their default retry policies, with the delays shortened. Measured for #1178.
/// </summary>
public class ConditionalPutLostReplyTests
{
    private static readonly byte[] Payload = Encoding.UTF8.GetBytes("{\"commitInfo\":{}}\n");

    private static readonly string Crc32c = ComputeCrc32c(Payload);

    // Castagnoli, big-endian and base64 as GCS reports it; the client validates an upload against it.
    private static string ComputeCrc32c(byte[] data)
    {
        uint crc = 0xFFFFFFFF;
        foreach (byte b in data)
        {
            crc ^= b;
            for (int k = 0; k < 8; k++)
                crc = (crc & 1) != 0 ? (crc >> 1) ^ 0x82F63B78u : crc >> 1;
        }
        crc = ~crc;
        return Convert.ToBase64String([(byte)(crc >> 24), (byte)(crc >> 16), (byte)(crc >> 8), (byte)crc]);
    }

    private static readonly string Md5 = Convert.ToBase64String(System.Security.Cryptography.MD5.Create().ComputeHash(Payload));

    public enum Loss
    {
        /// <summary>Nothing is lost: the baseline.</summary>
        None,

        /// <summary>The connection drops after the server stored the object.</summary>
        ConnectionReset,

        /// <summary>The client gives up waiting (HttpClient's own timeout) after the server stored the object.</summary>
        Timeout,

        /// <summary>The server stored the object and still answered 500.</summary>
        ServerError,
    }

    /// <summary>The requests a backend saw, and whether the object exists afterwards.</summary>
    private sealed class Store
    {
        public readonly ConcurrentDictionary<string, byte[]> Objects = new();
        public readonly List<string> Log = [];
        public int ContentPuts;
    }

    private static HttpResponseMessage Lose(Loss loss)
    {
        switch (loss)
        {
            case Loss.None:
                return null!;
            case Loss.ConnectionReset:
                throw new HttpRequestException("reset", new IOException("connection reset by peer"));
            case Loss.Timeout:
                throw new TaskCanceledException("timed out", new TimeoutException());
            default:
                return new HttpResponseMessage(HttpStatusCode.InternalServerError)
                {
                    Content = new StringContent("<Error><Code>InternalError</Code><Message>x</Message></Error>"),
                };
        }
    }

    private sealed class Handler(Func<HttpRequestMessage, byte[]?, HttpResponseMessage> respond, Store store)
        : HttpMessageHandler
    {
        protected override async Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request, CancellationToken cancellationToken)
        {
            byte[]? body = request.Content is null ? null : await request.Content.ReadAsByteArrayAsync();
            lock (store.Log)
                store.Log.Add($"{request.Method} {request.RequestUri!.PathAndQuery} [{body?.Length ?? 0}]");
            return respond(request, body);
        }
    }

    // ---------------------------------------------------------------- S3

    private sealed class S3Factory(HttpMessageHandler handler) : Amazon.Runtime.HttpClientFactory
    {
        public override HttpClient CreateHttpClient(IClientConfig clientConfig) => new(handler);
        public override bool UseSDKHttpClientCaching(IClientConfig clientConfig) => false;
    }

    private static (ITableFileSystem, Store) S3(Loss loss)
    {
        var store = new Store();
        var handler = new Handler((request, body) =>
        {
            string key = request.RequestUri!.AbsolutePath;
            if (request.Method != HttpMethod.Put)
                return new HttpResponseMessage(HttpStatusCode.NotFound);
            if (store.Objects.ContainsKey(key) && request.Headers.TryGetValues("If-None-Match", out _))
            {
                return new HttpResponseMessage(HttpStatusCode.PreconditionFailed)
                {
                    Content = new StringContent(
                        "<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you "
                        + "specified did not hold</Message></Error>"),
                };
            }
            store.Objects[key] = body!;
            if (Interlocked.Increment(ref store.ContentPuts) == 1 && loss != Loss.None)
                return Lose(loss);
            var ok = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
            ok.Headers.ETag = new System.Net.Http.Headers.EntityTagHeaderValue("\"e\"");
            return ok;
        }, store);
        var config = new AmazonS3Config
        {
            ServiceURL = "http://s3.test",
            ForcePathStyle = true,
            HttpClientFactory = new S3Factory(handler),
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED,
        };
        var client = new AmazonS3Client(new BasicAWSCredentials("a", "b"), config);
        return (new S3TableFileSystem(client, "bucket"), store);
    }

    // ---------------------------------------------------------------- Azure

    private static (ITableFileSystem, Store) Azure(Loss loss)
    {
        var store = new Store();
        var handler = new Handler((request, body) =>
        {
            string key = request.RequestUri!.AbsolutePath;
            if (request.Method != HttpMethod.Put)
                return new HttpResponseMessage(HttpStatusCode.NotFound);
            if (store.Objects.ContainsKey(key) && request.Headers.TryGetValues("If-None-Match", out _))
            {
                var conflict = new HttpResponseMessage(HttpStatusCode.Conflict)
                {
                    Content = new StringContent(
                        "<?xml version=\"1.0\" encoding=\"utf-8\"?><Error><Code>BlobAlreadyExists</Code>"
                        + "<Message>The specified blob already exists.</Message></Error>"),
                };
                conflict.Headers.Add("x-ms-error-code", "BlobAlreadyExists");
                return conflict;
            }
            store.Objects[key] = body!;
            if (Interlocked.Increment(ref store.ContentPuts) == 1 && loss != Loss.None)
                return Lose(loss);
            var created = new HttpResponseMessage(HttpStatusCode.Created) { Content = new ByteArrayContent([]) };
            created.Headers.ETag = new System.Net.Http.Headers.EntityTagHeaderValue("\"0x1\"");
            created.Content.Headers.LastModified = DateTimeOffset.UtcNow;
            return created;
        }, store);
        var options = new BlobClientOptions(BlobClientOptions.ServiceVersion.V2024_11_04)
        {
            Transport = new HttpClientTransport(new HttpClient(handler)),
        };
        options.Retry.Delay = TimeSpan.FromMilliseconds(1);
        options.Retry.MaxDelay = TimeSpan.FromMilliseconds(5);
        var container = new BlobContainerClient(new Uri("http://blob.test/account/container"), options);
        return (new AzureTableFileSystem(container), store);
    }

    // ---------------------------------------------------------------- GCS

    private sealed class GcsFactory(HttpMessageHandler handler) : Google.Apis.Http.HttpClientFactory
    {
        protected override HttpMessageHandler CreateHandler(CreateHttpClientArgs args) => handler;
    }

    private static (ITableFileSystem, Store) Gcs(Loss loss)
    {
        var store = new Store();
        const string session = "http://gcs.test/upload/session/1";
        string? pendingName = null;
        var handler = new Handler((request, body) =>
        {
            var uri = request.RequestUri!;
            string query = Uri.UnescapeDataString(uri.Query);
            if (request.Method == HttpMethod.Post && query.Contains("uploadType=resumable"))
            {
                // The object's name rides the initiation's (gzipped) JSON body; one object per test, so a fixed key.
                pendingName = "object";
                if (store.Objects.ContainsKey(pendingName))
                    return Json(HttpStatusCode.PreconditionFailed, "{\"error\":{\"code\":412,\"message\":\"pre\"}}");
                var started = new HttpResponseMessage(HttpStatusCode.OK) { Content = new ByteArrayContent([]) };
                started.Headers.Location = new Uri(session);
                return started;
            }
            if (request.Method == HttpMethod.Put && uri.AbsoluteUri == session)
            {
                string objectJson =
                    $"{{\"kind\":\"storage#object\",\"name\":\"{pendingName}\",\"bucket\":\"bucket\",\"generation\":\"1\","
                    + $"\"size\":\"{Payload.Length}\",\"md5Hash\":\"{Md5}\",\"crc32c\":\"{Crc32c}\"}}";
                if (body is { Length: 0 })
                {
                    // A status query ("bytes */N") after a failed chunk.
                    return store.Objects.ContainsKey(pendingName!)
                        ? Json(HttpStatusCode.OK, objectJson)
                        : new HttpResponseMessage((HttpStatusCode)308) { Content = new ByteArrayContent([]) };
                }
                store.Objects[pendingName!] = body!;
                if (Interlocked.Increment(ref store.ContentPuts) == 1 && loss != Loss.None)
                    return Lose(loss);
                return Json(HttpStatusCode.OK, objectJson);
            }
            return new HttpResponseMessage(HttpStatusCode.NotFound);
        }, store);
        var client = new StorageClientBuilder
        {
            BaseUri = "http://gcs.test/storage/v1/",
            UnauthenticatedAccess = true,
            HttpClientFactory = new GcsFactory(handler),
        }.Build();
        return (new GcsTableFileSystem(client, "bucket"), store);

        static HttpResponseMessage Json(HttpStatusCode status, string json) =>
            new(status) { Content = new StringContent(json, Encoding.UTF8, "application/json") };
    }

    public static TheoryData<string, Loss> Cases()
    {
        var data = new TheoryData<string, Loss>();
        foreach (string backend in new[] { "s3", "azure", "gcs" })
        foreach (Loss loss in Enum.GetValues(typeof(Loss)))
            data.Add(backend, loss);
        return data;
    }

    /// <summary>
    /// The outcome <c>TransactionLog.WriteCommitAsync</c> has to settle by reading the version back. S3's and Azure's
    /// clients re-send a create-if-absent PUT whose reply was lost, and the retry's 412/409 reads as "already exists"
    /// although the object is this write's own. GCS's resumable upload asks the session for its status instead and
    /// reports the write. If an SDK update changes either, this says so.
    /// </summary>
    [Theory]
    [MemberData(nameof(Cases))]
    public async Task ALandedWriteWhoseReplyIsLost_IsReportedAsTheSdkRetriesIt(string backend, Loss loss)
    {
        var (fs, store) = backend switch
        {
            "s3" => S3(loss),
            "azure" => Azure(loss),
            _ => Gcs(loss),
        };

        bool written = await fs.TryWriteAllBytesAsync("_delta_log/00000000000000000001.json", Payload);

        string transcript = string.Join("\n  ", store.Log);
        Assert.Single(store.Objects); // (S3's body is aws-chunked framing around the payload, so not compared)
        if (loss == Loss.None || backend == "gcs")
        {
            Assert.True(written, transcript);
        }
        else
        {
            // Two content PUTs: the one that landed, and the SDK's retry that found it there.
            Assert.False(written, transcript);
            Assert.Equal(2, store.Log.Count(request => request.StartsWith("PUT ", StringComparison.Ordinal)));
        }
    }
}
#endif
