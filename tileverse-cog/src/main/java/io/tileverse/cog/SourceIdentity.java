/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static java.util.Objects.requireNonNull;

import io.tileverse.storage.RangeReader;

/**
 * The identity of a COG object in the caches: the content identifier of its reader, made of the source and its version
 * when the storage reports one, and the size of the object. The size guards a source without a version: an object
 * replaced by one of another size misses the cache instead of reading a stale layout.
 *
 * @param contentIdentifier the {@link RangeReader#contentIdentifier() content identifier} of the reader
 * @param size the size of the object in bytes, or {@value #UNKNOWN_SIZE} when the reader does not know it
 */
record SourceIdentity(String contentIdentifier, long size) {

    static final long UNKNOWN_SIZE = -1;

    SourceIdentity {
        requireNonNull(contentIdentifier, "contentIdentifier cannot be null");
    }

    static SourceIdentity of(RangeReader reader) {
        return new SourceIdentity(reader.contentIdentifier(), reader.size().orElse(UNKNOWN_SIZE));
    }

    /** The identity as one string, for the sub-cache holding the entries of the object. */
    String key() {
        return contentIdentifier + "#" + size;
    }
}
