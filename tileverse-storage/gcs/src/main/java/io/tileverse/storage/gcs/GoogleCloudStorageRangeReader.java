/*
 * Copyright (c) 2025 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.gcs;

import static java.util.Objects.requireNonNull;

import com.google.cloud.ReadChannel;
import com.google.cloud.storage.Blob;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.Storage.BlobGetOption;
import com.google.cloud.storage.Storage.BlobSourceOption;
import com.google.cloud.storage.StorageException;
import io.tileverse.io.ByteRange;
import io.tileverse.storage.AbstractRangeReader;
import io.tileverse.storage.NotFoundException;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.batch.BatchSettings;
import io.tileverse.storage.batch.CoalescingPolicy;
import io.tileverse.storage.batch.FetchTargets;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import lombok.extern.slf4j.Slf4j;

/**
 * A RangeReader implementation that reads from Google Cloud Storage.
 *
 * <p>This class enables reading data stored in Google Cloud Storage buckets using the Google Cloud Storage client
 * library for Java.
 *
 * <p>Batched reads merge nearby ranges and run fetches concurrently on the shared batch executor under the
 * {@link BatchSettings} of the Storage the reader was opened from; worst-case amplification is the requested bytes plus
 * the merged gaps. A request longer than the fetch cap may be read in parallel pieces. A fetch joining requests in
 * ascending order without overlap reads through one read channel straight into their targets.
 */
@Slf4j
final class GoogleCloudStorageRangeReader extends AbstractRangeReader implements RangeReader {

    /**
     * Host of the public Google Cloud Storage API, what {@code StorageOptions.getHost()} reports (with a trailing
     * slash) when no host override is configured. Google exposes its default host only through the protected
     * {@code ServiceOptions.getDefaultHost()}.
     */
    static final String DEFAULT_HOST = "https://storage.googleapis.com";

    private final Storage storage;
    private final String host;
    private final String bucket;
    private final String objectName;
    private final Optional<String> userProject;
    private final BatchSettings batchSettings;

    private final AtomicReference<OptionalLong> contentLength = new AtomicReference<>();

    /**
     * Creates a new GoogleCloudStorageRangeReader for the specified GCS object.
     *
     * <p>Construction performs no I/O. A missing object is reported by the first {@link #readRange(long, int)} or
     * {@link #size()} call instead of at construction time.
     *
     * @param storage The GCS Storage client to use
     * @param host the host targeted by the client, part of the source identifier because the same bucket and object on
     *     two hosts are two different objects
     * @param bucket The GCS bucket name
     * @param objectName The GCS object name
     * @param userProject the project to bill for a Requester Pays bucket, if any
     */
    GoogleCloudStorageRangeReader(
            Storage storage, String host, String bucket, String objectName, Optional<String> userProject) {
        this(storage, host, bucket, objectName, userProject, BatchSettings.objectStoreDefaults());
    }

    /**
     * Creates a reader with the batch settings of the Storage it belongs to.
     *
     * @param storage The GCS Storage client to use
     * @param host the host targeted by the client
     * @param bucket The GCS bucket name
     * @param objectName The GCS object name
     * @param userProject the project to bill for a Requester Pays bucket, if any
     * @param batchSettings the merge policy and in-flight bound for batched reads
     */
    GoogleCloudStorageRangeReader(
            Storage storage,
            String host,
            String bucket,
            String objectName,
            Optional<String> userProject,
            BatchSettings batchSettings) {
        this.storage = requireNonNull(storage, "Storage client cannot be null");
        this.host = requireNonNull(host, "Host cannot be null");
        this.bucket = requireNonNull(bucket, "Bucket name cannot be null");
        this.objectName = requireNonNull(objectName, "Object name cannot be null");
        this.userProject = requireNonNull(userProject, "userProject cannot be null");
        this.batchSettings = requireNonNull(batchSettings, "BatchSettings cannot be null");
    }

    BatchSettings batchSettings() {
        return batchSettings;
    }

    @Override
    protected int readRangeNoFlip(final long offset, final int actualLength, ByteBuffer target) {
        return readFromObject(offset, actualLength, reader -> readFully(reader, actualLength, target));
    }

    /**
     * Reads a joined fetch through one read channel, straight into the targets of its requests. The bytes between two
     * requests are read and dropped: a seek inside the fetch would restart the download.
     */
    @Override
    protected int readJoinedFetch(ByteRange range, FetchTargets targets) {
        return readFromObject(range.offset(), range.length(), reader -> targets.read(reader, 0, range.length()));
    }

    /**
     * Opens a read channel on a range of the current object generation and reads the range with {@code read}.
     * Translates the failures of the GCS client into the storage exception hierarchy.
     */
    private int readFromObject(long offset, int length, ChannelRead read) {
        try {
            final long start = System.nanoTime();
            try (ReadChannel reader = storage.reader(BlobId.of(bucket, objectName), readOptions())) {
                reader.seek(offset);
                reader.limit(offset + length);
                int totalBytesRead = read.from(reader);
                if (log.isDebugEnabled()) {
                    long end = System.nanoTime();
                    long millis = Duration.ofNanos(end - start).toMillis();
                    log.debug("range:[{} +{}], time: {}ms]", offset, length, millis);
                }
                return totalBytesRead;
            }
        } catch (StorageException e) {
            throw SdkExceptionMapper.map(e, objectName);
        } catch (IOException e) {
            throw new io.tileverse.storage.StorageException("Failed to read range from GCS: " + e.getMessage(), e);
        }
    }

    private static int readFully(ReadChannel reader, int length, ByteBuffer target) throws IOException {
        int totalBytesRead = 0;
        while (totalBytesRead < length) {
            int bytesRead = reader.read(target);
            if (bytesRead == -1) {
                break;
            }
            totalBytesRead += bytesRead;
        }
        return totalBytesRead;
    }

    private BlobSourceOption[] readOptions() {
        return userProject
                .map(p -> new BlobSourceOption[] {BlobSourceOption.userProject(p)})
                .orElseGet(() -> new BlobSourceOption[0]);
    }

    @Override
    protected CoalescingPolicy coalescingPolicy() {
        return batchSettings.coalescingPolicy();
    }

    @Override
    protected int maxConcurrentFetches() {
        return batchSettings.concurrencyCap();
    }

    @Override
    protected int minPieceBytes() {
        return batchSettings.minPieceBytes();
    }

    @Override
    public OptionalLong size() {
        OptionalLong known = contentLength.get();
        if (known == null) {
            known = contentLength.updateAndGet(current -> current != null ? current : fetchSize());
        }
        return known;
    }

    private OptionalLong fetchSize() {
        List<BlobGetOption> getOpts = new ArrayList<>();
        getOpts.add(BlobGetOption.fields(Storage.BlobField.SIZE));
        userProject.ifPresent(p -> getOpts.add(BlobGetOption.userProject(p)));
        Blob blob;
        try {
            blob = storage.get(BlobId.of(bucket, objectName), getOpts.toArray(BlobGetOption[]::new));
        } catch (StorageException e) {
            throw SdkExceptionMapper.map(e, objectName);
        }
        if (blob == null) {
            throw new NotFoundException("GCS object not found: gs://" + bucket + "/" + objectName);
        }
        Long size = blob.getSize();
        return size == null ? OptionalLong.empty() : OptionalLong.of(size.longValue());
    }

    @Override
    public String getSourceIdentifier() {
        String normalizedHost = withoutTrailingSlash(host);
        if (DEFAULT_HOST.equals(normalizedHost)) {
            return "gs://" + bucket + "/" + objectName;
        }
        return normalizedHost + "/" + bucket + "/" + objectName;
    }

    /** Keeps {@code http://host:4443} and {@code http://host:4443/} rendering as the same source. */
    private static String withoutTrailingSlash(String host) {
        if (host.endsWith("/")) {
            return host.substring(0, host.length() - 1);
        }
        return host;
    }

    @Override
    public void close() {
        // Google Cloud Storage client is typically managed externally and should be closed by the caller
    }

    /** Reads the opened range out of a read channel and returns the number of bytes consumed. */
    @FunctionalInterface
    private interface ChannelRead {
        int from(ReadChannel reader) throws IOException;
    }
}
