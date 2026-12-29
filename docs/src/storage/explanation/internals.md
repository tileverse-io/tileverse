# How tileverse-storage works

This page explains the internal design of `tileverse-storage`, with a focus on the `RangeReader` path: how one API covers different backends, how reads are cached and batched, and where a new backend plugs in.

![System Context Diagram](../../assets/images/storage/structurizr-SystemContext.svg)

## Design decisions

1.  **Synchronous API**: We chose a blocking API over `CompletableFuture` or Reactor. This simplifies the implementation of complex logic (like caching and retries) and aligns with Java's `FileChannel` and standard `InputStream` patterns, as expected by most format parsers.
2.  **ByteBuffers**: All data transfer happens via `java.nio.ByteBuffer`. This allows for off-heap storage, direct memory mapping, and efficient I/O operations without unnecessary array copying.
3.  **Thread Safety**: All implementations must be thread-safe. State (like connection pools) is shared, but individual read operations are isolated.

```java
public interface RangeReader extends Closeable {
    // The fundamental operation; failures throw the unchecked StorageException
    int readRange(long offset, int length, ByteBuffer target);

    // Metadata
    OptionalLong size();
    String getSourceIdentifier();
}
```

## Implementation layers

![Core Module Components](../../assets/images/storage/structurizr-CoreComponents.svg)

`AbstractRangeReader` validates the arguments, manages the buffer positions, and leaves the fetch of the bytes to its subclasses, through `readRangeNoFlip`.

The backends do the network or disk I/O:

*   **`FileRangeReader`**: Wraps a `FileChannel` opened lazily by the file's real path and closed after the idle timeout with no read in progress. A stale NFS handle or a closed channel retires the channel, and the read resumes on a fresh one after the bytes already read, three attempts per call. Identifies the file by its real path. Uses the OS page cache.
*   **`HttpRangeReader`**: Uses `java.net.http.HttpClient` to issue `GET` requests with `Range` headers. The `HttpClient` is refcounted at the `HttpStorage` level (via `HttpClientCache`) and shared across sibling readers; per-reader `close()` is a no-op, as for S3, Azure and GCS. The client shuts down only when the last `HttpStorage` holding a lease closes.
*   **`S3RangeReader`**: Wraps the AWS SDK v2 and maps its exceptions to `StorageException`. Uses an `S3AsyncClient` refcounted by `S3ClientCache` at the `S3Storage` level.
*   **Azure and GCS**: Similar wrappers for their SDKs, with matching refcounted client caches.

The decorators add behavior without changing the backends. They stack as `BlockAlignedRangeReader` above `CachingRangeReader` above the backend:

*   **`CachingRangeReader`**: Intercepts `readRange` and `readRanges`, and looks up the exact `(offset, length)` requested in an in-memory Caffeine cache. On a miss, it calls the delegate, stores the result under that exact key, and returns the data. When another read of the same reader is already fetching the range, the read waits for that fetch instead of starting its own. If the uncached ranges of a read add up to more than the reader's read-size limit, the reader reads them directly into the caller's buffers and does not cache them. The cache lives in the data pool of the `CacheManager`, which it shares with the decoded vector tiles. Its entries are grouped by the `contentIdentifier()` of the delegate: the `getSourceIdentifier()`, plus `@` and the `version()` when the version is known. This is why S3 and GCS readers over a non-default endpoint include the endpoint in their identifier: the same bucket and key on two endpoints must never share cached bytes. A local file identifies as its real path, and a file reached through a symlink or another spelling of its path uses the same cached ranges.
*   **`BlockAlignedRangeReader`**: Expands a request that falls fully inside a declared byte region (e.g., "bytes 100-150" inside a declared header region) to the blocks that cover it (e.g., "bytes 0-4095"), fetched from its delegate in one batch call. Requests outside the declared regions pass through untouched. Stacked above `CachingRangeReader`, the cache then stores the aligned blocks: block-grain caching inside declared regions, exact-grain caching elsewhere.

## Batched reads

`RangeReader.readRanges(List<RangeRequest>)` reads several ranges in one call. The cache forwards its misses as one call to its delegate, leaving out the ranges already being fetched by another read through the same reader. The aligner expands the requests inside its regions to blocks and removes the duplicates before it forwards them.

Each backend plans a batch before fetching. Nearby ranges merge into one fetch when the gap between them costs less than a second round trip: `maxGap = ttfb * bandwidth * (1/utilization - 1)`, the model behind Apache Arrow's [`CacheOptions`](https://github.com/apache/arrow/blob/main/cpp/src/arrow/io/caching.h) and [GDAL's multi-range merging](https://gdal.org/user/configoptions.html#GDAL_HTTP_MERGE_CONSECUTIVE_RANGES). That gives about 350 KB for object stores and 230 KB for plain HTTP. A merged fetch holds at most 32 MiB, the default of `storage.batch.max-fetch`.

A range longer than `storage.batch.max-fetch` is read in parallel pieces, straight into its target, if it is long enough for two of them. A piece is a fetch of its own. It holds at least the bytes of the batch divided by the number of fetches in flight, because more pieces than that would wait for their turn. It also holds at least 8 MiB on object stores and 16 MiB over HTTP, because a piece costs a round trip. With 8 fetches in flight:

*   One range of 256 MiB is read in 8 pieces of 32 MiB.
*   Seven ranges of 60 MiB are read whole: they already fill the fetches in flight.

The pieces are separate requests. If the object changes during the read, they may come from two versions of it, as the fetches of one batch may. `readRange` never cuts its range into pieces.

The backends run the fetches in different ways:

*   **S3**: a planned fetch, or a piece of a large range, is one async `GetObject`, at most `storage.batch.max-in-flight-fetches` of them at once (default 8). A completion admits the next fetch.
*   **GCS and Azure**: up to `storage.batch.max-in-flight-fetches` planned fetches, pieces included, run at once on a shared executor: virtual threads on Java 24+, a bounded daemon pool before. Java 21 to 23 keep a carrier thread busy while a virtual thread waits inside `synchronized` code, and batch fetches wait that way.
*   **HTTP**: the planned fetches travel in groups of non-overlapping fetches, up to `storage.batch.max-in-flight-fetches` GETs at once. A group closes at 100 fetches, or when it holds as many bytes as the shortest piece allowed in the batch, 16 MiB or more. A batch of tiles therefore stays one GET, and a large batch has several in flight. A group is one multi-range GET (`Range: bytes=a-b,c-d,...`), or a plain range GET if it has a single fetch. Each answer is parsed as it streams, and a single-range answer holding the whole group is streamed with gap skips. A second round reads the fetches left unread, with one GET each: a fetch missing from an answer or cut short in it, and the groups refused by the server. With merging disabled, the reader sends one GET per fetch from the start.

    A server refuses a multi-range GET when it answers 200, 400, or a single range leaving out bytes requested inside the object. Cloudflare R2 answers 400 on the public URLs of its buckets. A 200 to ranges starting at or past the end of the object is no refusal: they report 0 bytes. The batch keeps what the other groups have read, and the groups not sent yet go to the second round. The HTTP readers of the process remember the refusal for an hour, and their batches send one GET per fetch. If the server never answered a multi-range GET with its ranges, the refusal counts for the whole server (scheme, host and port). If it did, the refusal counts for that file only.

    One GET per fetch means many small requests, and 8 at a time are slow on a distant server. If the refusal came over HTTP/2, a batch has up to 32 GETs in flight: they share one connection. The batch that met the refusal reads its second round this way too. With a pool of platform threads the number is the size of the pool, at least 8 and at most 32, because more GETs than threads would only wait. Over HTTP/1.1 it stays 8, because each GET in flight needs a connection of its own. A value set for `storage.batch.max-in-flight-fetches` always wins.

    Some servers support multi-range GETs for a part of their files. If a file without them is read first, the other files are read without them too until the hour ends. This costs round trips, and the bytes read are the same.

*   **Local files**: a batch joins its abutting requests into runs of at most 32 MiB, bridges no gap, cuts no large range, and reads one run at a time. A run of direct buffers lands in the targets of its requests with vectored reads, on the reader's channel when no other vectored read holds it, otherwise on an extra channel. A run holding a heap buffer is read request by request, because a vectored read would make the JDK cache a temporary direct buffer per heap buffer on the reading thread.

A merged fetch writes the bytes of each request straight into its target and drops the gap bytes as they arrive. Only a fetch of overlapping or repeated requests borrows heap scratch for its whole extent: the peak scratch of one batch is at most the in-flight bound times the max-fetch cap. If the bound is not set, it is 8, or up to 32 for a batch over HTTP/2 after a refusal. A batch fetches the requested bytes plus the merged gaps, never more than the max-fetch cap per merged fetch, and reads the requests outside any merge exactly.

`readRanges` returns a `BatchReadResult` with the bytes read per request and what the call cost: the backend requests issued, the bytes transferred with the bridged gaps, and the bytes served from a cache. Compare `bytesTransferred()` with `bytesRequested()` to see what a gap setting buys on a real workload. [Configure for performance](../how-to/configure.md#batched-reads) lists the parameters.

## Clients and connections

A TLS handshake per request would slow reads down. The storages opened with the same configuration share one SDK client and its connection pool, and closing the last of them closes the client. Keep the `Storage` open, and open one `RangeReader` per file, not one per tile.

The S3 storages opened from a URI or a `StorageConfig` share one AWS CRT HTTP client, with no Netty on the classpath. It keeps one connection pool per host, sized from the memory limit seen by the JVM: 50 to 500 connections. Native memory does not grow with the number of endpoints. [System Properties](../how-to/configure.md#system-properties) lists the settings.

The HTTP readers of a process share one limit per server (scheme, host and port): 50 range requests in flight, whatever their `Storage` and their credentials. The limit also holds for an `HttpClient` passed to `HttpStorageProvider.open`. It exists for HTTP/2, where the requests to a server share one connection: the JDK client fails a request above the number of streams allowed by the server instead of waiting.

*   A range request counts from just before it is sent until its body has been read to the end or closed. Single reads and batches count alike.
*   `HEAD` requests and the streams of `Storage.read` do not count. The caller decides how long such a stream stays open, and a few forgotten ones would block the readers.
*   The other reads wait in order of arrival. A waiting read fails when the server has sent no byte to any range request for 30 seconds. A busy server keeps sending bytes, and the reads wait for it.

## Runtime view

### Basic File Range Reading
![Basic File Read](../../assets/images/storage/structurizr-BasicFileRead.svg)

### HTTP Range Reading with Authentication
![HTTP Range Read](../../assets/images/storage/structurizr-HttpRangeRead.svg)

### Cache Miss Scenario
![Cache Miss](../../assets/images/storage/structurizr-CacheMissScenario.svg)

### Block-Aligned Read inside a Declared Region
![Block-Aligned Read](../../assets/images/storage/structurizr-BlockAlignedRead.svg)

## Service Provider Interface (SPI)

`StorageFactory` finds the backends at runtime, for applications driven by configuration:

1.  **Discovery**: Uses `java.util.ServiceLoader` to find registered `StorageProvider` implementations.
2.  **Resolution**: `StorageFactory.open` and `findProvider(StorageConfig)` resolve the provider named by `storage.provider`. With none named, the providers answer `canProcess(StorageConfig)` from the URI scheme, with no request sent, and an `http(s)` URI opens the HTTP provider. Among several providers claiming one scheme the lowest `getOrder()` wins, and equal orders are an error.
3.  **Per-key reads**: `Storage.openRangeReader(String key)` on the returned `Storage` produces a `RangeReader` for a single object under the storage root.
4.  **Extensibility**: Users can write their own backend (e.g., `FtpStorageProvider`) and register it via `META-INF/services` without forking the codebase.

## Dependency structure

![Container Diagram](../../assets/images/storage/structurizr-Containers.svg)

The core module has no heavy dependency. An application without cloud backends gets no cloud SDK, and none of their conflicts:

*   `tileverse-storage-core`: Only depends on SLF4J, the JSpecify annotations and Caffeine.
*   `tileverse-storage-s3`: Pulls in the AWS SDK.
*   `tileverse-storage-azure`: Pulls in the Azure SDK.
*   `tileverse-storage-gcs`: Pulls in the Google Cloud Storage client.

Consumers pick the providers they need.
