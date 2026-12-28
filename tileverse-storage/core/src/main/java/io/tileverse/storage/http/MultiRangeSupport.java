/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Optional;
import java.util.function.LongSupplier;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Whether one HTTP server answers multi-range GETs. The readers of the process share it: after a refusal they send one
 * GET per fetch, instead of finding out the refusal one by one.
 *
 * <p>A server may ignore the {@code Range} header of any request, and its support may depend on the path. How far a
 * refusal reaches depends on the earlier answers. If the server never answered a multi-range GET with its ranges, the
 * refusal counts for the whole server. If it did, the refusal counts for the refused file only.
 *
 * <p>A refusal is forgotten after {@link #REFUSAL_LIFETIME}. A wrong one costs speed, never bytes.
 */
@NullMarked
final class MultiRangeSupport {

    static final Duration REFUSAL_LIFETIME = Duration.ofHours(1);

    /** A server is remembered until the process ends, and may have any number of files. */
    private static final int MAX_REFUSED_FILES = 10_000;

    private final LongSupplier nanoTime;
    private final Cache<URI, Refusal> fileRefusals;

    @Nullable
    @SuppressWarnings("java:S3077") // Refusal is an immutable record; volatile publishes each fresh reference
    private volatile Refusal serverRefusal;

    private volatile boolean answeredBefore;

    /**
     * A refused multi-range GET.
     *
     * @param version the HTTP version of the answer
     * @param atNanos when it arrived, by the clock of the constructor
     */
    record Refusal(HttpClient.Version version, long atNanos) {}

    /** @param nanoTime the clock measuring the age of the refusals, as {@link System#nanoTime} does */
    MultiRangeSupport(LongSupplier nanoTime) {
        this.nanoTime = nanoTime;
        this.fileRefusals = Caffeine.newBuilder()
                .maximumSize(MAX_REFUSED_FILES)
                .expireAfterWrite(REFUSAL_LIFETIME)
                .ticker(nanoTime::getAsLong)
                .build();
    }

    /** Returns the refusal of the server, or else the one of {@code file}. Empty once it is forgotten. */
    Optional<Refusal> refusalFor(URI file) {
        Refusal ofServer = serverRefusal;
        if (ofServer != null && !isForgotten(ofServer)) {
            return Optional.of(ofServer);
        }
        return Optional.ofNullable(fileRefusals.getIfPresent(file));
    }

    private boolean isForgotten(Refusal refusal) {
        long age = nanoTime.getAsLong() - refusal.atNanos();
        return age >= REFUSAL_LIFETIME.toNanos();
    }

    /** Remembers that the server refused a multi-range GET of {@code file}, answering over {@code version}. */
    void refused(URI file, HttpClient.Version version) {
        Refusal refusal = new Refusal(version, nanoTime.getAsLong());
        if (answeredBefore) {
            fileRefusals.put(file, refusal);
        } else {
            serverRefusal = refusal;
        }
    }

    /** Remembers that the answer to a multi-range GET held two or more of its fetches. */
    void answered() {
        answeredBefore = true;
    }
}
