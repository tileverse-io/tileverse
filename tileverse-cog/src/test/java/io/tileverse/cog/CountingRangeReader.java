/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A {@link RangeReader} decorator counting round trips to its delegate and recording every requested range.
 *
 * <p>A {@link #readRanges(List)} call counts once however many ranges it holds, which tells a batched request apart
 * from a series of single ones.
 *
 * <p>Each instance has a source identifier of its own. A cache over it is keyed by that identifier, and never serves
 * ranges cached by other readers of the same file: the counts cover this reader's history, not the test suite's.
 */
public final class CountingRangeReader implements RangeReader {

    private static final AtomicInteger INSTANCES = new AtomicInteger();

    private final RangeReader delegate;
    private final String sourceIdentifier;
    private final AtomicInteger calls = new AtomicInteger();
    private final List<long[]> recorded = Collections.synchronizedList(new ArrayList<>());
    private final List<Integer> rangesPerCall = Collections.synchronizedList(new ArrayList<>());

    public CountingRangeReader(RangeReader delegate) {
        this(delegate, delegate.getSourceIdentifier() + "#counted-" + INSTANCES.incrementAndGet());
    }

    /**
     * A counting reader identifying as {@code sourceIdentifier}: given the identifier of another counting reader over
     * the same bytes, this one shares its cache entries, as a reader reopening an object does.
     */
    public CountingRangeReader(RangeReader delegate, String sourceIdentifier) {
        this.delegate = delegate;
        this.sourceIdentifier = sourceIdentifier;
    }

    @Override
    public int readRange(long offset, int length, ByteBuffer target) {
        calls.incrementAndGet();
        rangesPerCall.add(1);
        recorded.add(new long[] {offset, length});
        return delegate.readRange(offset, length, target);
    }

    @Override
    public BatchReadResult readRanges(List<RangeRequest> requests) {
        calls.incrementAndGet();
        rangesPerCall.add(requests.size());
        for (RangeRequest request : requests) {
            recorded.add(new long[] {request.range().offset(), request.range().length()});
        }
        return delegate.readRanges(requests);
    }

    /**
     * The number of {@code readRange}/{@code readRanges} invocations so far.
     *
     * @return the invocation count
     */
    public int calls() {
        return calls.get();
    }

    /**
     * Every requested range so far, as {@code [offset, length]} pairs in invocation order; a batched
     * {@link #readRanges(List)} call contributes one entry per range in the batch.
     *
     * @return an immutable snapshot of the recorded ranges
     */
    public List<long[]> recorded() {
        synchronized (recorded) {
            return List.copyOf(recorded);
        }
    }

    /**
     * The number of ranges requested by each call so far, in invocation order: one for a {@code readRange} call.
     *
     * @return an immutable snapshot of the range counts
     */
    public List<Integer> rangesPerCall() {
        synchronized (rangesPerCall) {
            return List.copyOf(rangesPerCall);
        }
    }

    @Override
    public OptionalLong size() {
        return delegate.size();
    }

    @Override
    public String getSourceIdentifier() {
        return sourceIdentifier;
    }

    @Override
    public void close() throws IOException {
        delegate.close();
    }
}
