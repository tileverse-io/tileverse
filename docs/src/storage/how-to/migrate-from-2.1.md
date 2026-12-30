# Migrating from 2.1

Version 2.2 moves the general-purpose I/O classes and the caches out of `tileverse-storage-core`, into two new modules:

- `io.tileverse.io:tileverse-io` holds the `io.tileverse.io` package: `ByteBufferPool`, `ByteRange`, `IOFunction`, and the stream and channel adapters over buffers.
- `io.tileverse.cache:tileverse-cache` holds the `io.tileverse.cache` package.

`tileverse-storage-core` depends on both modules. A project depending on it builds unchanged, and the packages keep their names.

## Adapters back in `io.tileverse.io`

The adapters of `io.tileverse.storage.adapters` that do not need a `RangeReader` move to `io.tileverse.io`, their package in 2.0. The classes of the old package remain, deprecated, and are removed in 2.3.0.

| Deprecated in 2.2 | Replacement |
| --- | --- |
| `io.tileverse.storage.adapters.ByteBufferOutputStream` | `io.tileverse.io.ByteBufferOutputStream` |
| `io.tileverse.storage.adapters.ByteBufferSinkException` | `io.tileverse.io.ByteBufferSinkException` |
| `io.tileverse.storage.adapters.ReadableByteChannelDataInput` | `io.tileverse.io.ReadableByteChannelDataInput` |
| `io.tileverse.storage.adapters.SeekableByteChannelDataInput` | `io.tileverse.io.SeekableByteChannelDataInput` |
| `io.tileverse.storage.adapters.SeekableByteChannelImageInputStream` | `io.tileverse.io.SeekableByteChannelImageInputStream` |

Each deprecated class extends its replacement. The deprecated `SeekableByteChannelDataInput` does not extend the deprecated `ReadableByteChannelDataInput`: assign it to the type of `io.tileverse.io` instead. The classes in `io.tileverse.io` are not final, and can be extended.

`RangeReaderReadableByteChannel` and `RangeReaderSeekableByteChannel` stay in `io.tileverse.storage.adapters`.

## Cached entries stay until the pool is full

In 2.1 an unused entry left the caches after a fixed time: 5 minutes for the byte ranges, 10 minutes for the PMTiles directories and the VersaTiles tile indexes. They stay until their pool needs the room, and an idle process keeps up to the size of both pools, 30% of the heap by default. `io.tileverse.cache.data.expire-after-access` and `io.tileverse.cache.metadata.expire-after-access` set an expiry for each pool: `5m` and `10m` keep the times of 2.1. The decoded vector tiles still expire after 10 seconds.

If the files of a source without a version are replaced in place, as on an HTTP server that rejects `HEAD`, close their readers, clear the caches and open the files again. [Caching Layers](configure.md#caching-layers) lists the steps.

In a `PartitionSpec`, `expireAfterAccess` may be `null`. The partition then takes the expiry of its pool, as with the new constructor `PartitionSpec(Weigher)`.

## HTTP requests in flight

A process sends at most 50 range requests at once to one HTTP server, and the other reads wait for their turn. 2.1 had no limit. An application reading more than 50 ranges at once from an HTTP/1.1 server can raise `io.tileverse.storage.http-client.max-concurrency`. For an HTTP/2 server, keep it below the number of streams allowed by the server. A waiting read fails with a `TransientStorageException` when the server sends no byte for 30 seconds. [System Properties](configure.md#system-properties) lists the settings.

Some servers refuse a request for several ranges. The readers of the process share the refusal for an hour, and their batches send one GET per merged range during that time. The refusal counts for the whole server. If the server answered such a request with its ranges before, the refusal counts for that file only. In 2.1 each reader found out by itself. [Batched reads](../explanation/internals.md#batched-reads) explains the rule.

`storage.batch.max-in-flight-fetches` declares no default, because the number depends on the server when the parameter is not set: see [Batched reads](configure.md#batched-reads). `BatchSettings.maxInFlightFetches()` returns an `OptionalInt` instead of an `int`, empty when the parameter is not set.

## Large ranges read in pieces

`readRanges` may read a range longer than `storage.batch.max-fetch`, 32 MiB by default, in parallel pieces. 2.1 sent one request for it. `BatchReadResult.fetches()` counts the requests of the pieces. If the object changes during the read, the pieces may come from two versions of it. `readRange` never cuts its range into pieces.

Before Java 24, many large ranges read at once over HTTP, Azure or Google Cloud Storage may take longer than in 2.1, because their pieces share one pool of threads. Over HTTP the limit of 50 requests per server has the same effect with any executor. [Batched reads](configure.md#batched-reads) tells what to do in both cases.

Over HTTP, a batch above 16 MiB may be sent as several multi-range requests, where 2.1 sent one for up to 100 merged ranges. `fetches()` counts them too. [Batched reads](../explanation/internals.md#batched-reads) explains both rules.

`BatchPlanner.plan` takes two more arguments, the number of fetches in flight and the shortest piece. It returns a `BatchPlan` instead of a list of fetches.

A plan may hold several pieces of one request. `BatchRunner.run` counts the bytes of such a request once all the fetches have ended. A caller running the fetches itself passes the bytes read by each fetch to `BatchCounts.add()`, and then calls `BatchCounts.settle()` once. Until then the count of the request is 0, and the position of its target does not move.
