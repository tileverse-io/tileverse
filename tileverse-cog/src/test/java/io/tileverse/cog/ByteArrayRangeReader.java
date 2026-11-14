/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.storage.AbstractRangeReader;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.cache.CachingRangeReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicLong;

/** A {@link RangeReader} over a heap byte array, standing in for a real backend in engine unit tests. */
public final class ByteArrayRangeReader extends AbstractRangeReader implements RangeReader {

    /**
     * Numbers each instance's source identifier: {@link CachingRangeReader} keys a shared cache by it, and two arrays
     * under one identifier would serve each other's bytes.
     */
    private static final AtomicLong SEQUENCE = new AtomicLong();

    private final byte[] data;
    private final String sourceIdentifier = "mem:test/" + SEQUENCE.incrementAndGet();

    public ByteArrayRangeReader(byte[] data) {
        this.data = data;
    }

    @Override
    protected int readRangeNoFlip(long offset, int length, ByteBuffer target) {
        if (offset >= data.length) {
            return 0;
        }
        int available = (int) Math.min(length, data.length - offset);
        target.put(data, (int) offset, available);
        return available;
    }

    @Override
    public OptionalLong size() {
        return OptionalLong.of(data.length);
    }

    @Override
    public String getSourceIdentifier() {
        return sourceIdentifier;
    }

    @Override
    public void close() throws IOException {
        // nothing to release: the bytes are held in memory
    }
}
