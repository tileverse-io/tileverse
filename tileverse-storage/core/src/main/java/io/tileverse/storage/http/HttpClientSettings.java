/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import io.tileverse.storage.spi.ProcessSettings;
import java.time.Duration;
import java.util.Objects;
import org.jspecify.annotations.NullMarked;

/**
 * Settings of the {@link RequestLimit} of an HTTP server, read through {@link ProcessSettings}. They belong to the
 * process because a limit shared by Storages has no Storage to take its parameters from.
 *
 * @param maxConcurrency range requests in flight per server
 * @param stalledServerTimeout how long a server may send no byte before the reads waiting for it fail
 */
@NullMarked
record HttpClientSettings(int maxConcurrency, Duration stalledServerTimeout) {

    static final String MAX_CONCURRENCY = "io.tileverse.storage.http-client.max-concurrency";
    static final String STALLED_SERVER_TIMEOUT = "io.tileverse.storage.http-client.stalled-server-timeout";

    /** Half of the 100 streams per connection recommended to HTTP/2 servers by RFC 9113 as a minimum. */
    static final int DEFAULT_MAX_CONCURRENCY = 50;

    static final Duration DEFAULT_STALLED_SERVER_TIMEOUT = Duration.ofSeconds(30);

    HttpClientSettings {
        Objects.requireNonNull(stalledServerTimeout, "stalledServerTimeout");
        if (maxConcurrency <= 0) {
            throw new IllegalArgumentException("maxConcurrency must be positive: " + maxConcurrency);
        }
        if (stalledServerTimeout.isZero() || stalledServerTimeout.isNegative()) {
            throw new IllegalArgumentException("stalledServerTimeout must be positive: " + stalledServerTimeout);
        }
    }

    static HttpClientSettings ofProcess() {
        return resolve(ProcessSettings.ofProcess());
    }

    static HttpClientSettings resolve(ProcessSettings process) {
        int maxConcurrency = process.positiveInt(MAX_CONCURRENCY, DEFAULT_MAX_CONCURRENCY);
        Duration stalledServerTimeout =
                process.positiveDuration(STALLED_SERVER_TIMEOUT, DEFAULT_STALLED_SERVER_TIMEOUT);
        return new HttpClientSettings(maxConcurrency, stalledServerTimeout);
    }
}
