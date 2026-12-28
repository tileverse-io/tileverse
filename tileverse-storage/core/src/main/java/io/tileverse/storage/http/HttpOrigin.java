/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import java.util.function.LongSupplier;
import org.jspecify.annotations.NullMarked;

/**
 * What the readers of the process share about one HTTP server: the limit of its requests in flight, and whether it
 * answers multi-range GETs. A server is a scheme, a host and a port.
 */
@NullMarked
final class HttpOrigin {

    private final RequestLimit limit;
    private final MultiRangeSupport multiRange;

    /**
     * @param server the scheme, host and port of the server, quoted in failures
     * @param settings the settings of its limit
     * @param nanoTime the clock measuring the age of its refusals, as {@link System#nanoTime} does
     */
    HttpOrigin(String server, HttpClientSettings settings, LongSupplier nanoTime) {
        this.limit = new RequestLimit(server, settings);
        this.multiRange = new MultiRangeSupport(nanoTime);
    }

    /** Returns the limit of range requests in flight against the server. */
    RequestLimit limit() {
        return limit;
    }

    /** Returns what is known about the multi-range GETs of the server. */
    MultiRangeSupport multiRange() {
        return multiRange;
    }
}
