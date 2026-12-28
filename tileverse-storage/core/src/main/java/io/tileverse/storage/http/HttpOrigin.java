/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import org.jspecify.annotations.NullMarked;

/** The limit of one HTTP server, shared by the readers of the process. A server is a scheme, a host and a port. */
@NullMarked
final class HttpOrigin {

    private final RequestLimit limit;

    /**
     * @param server the scheme, host and port of the server, quoted in failures
     * @param settings the settings of its limit
     */
    HttpOrigin(String server, HttpClientSettings settings) {
        this.limit = new RequestLimit(server, settings);
    }

    /** Returns the limit of range requests in flight against the server. */
    RequestLimit limit() {
        return limit;
    }
}
