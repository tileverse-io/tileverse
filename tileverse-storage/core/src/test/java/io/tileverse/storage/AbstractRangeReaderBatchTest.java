/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage;

import static io.tileverse.storage.RangeReaderTestSupport.counts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

import io.tileverse.io.ByteBufferPool;
import io.tileverse.io.ByteRange;
import io.tileverse.storage.batch.CoalescingPolicy;
import io.tileverse.storage.batch.FetchTargets;
import io.tileverse.storage.cache.CachingRangeReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

/**
 * Contract tests for the batched {@link AbstractRangeReader#readRanges} template. Planning honors the protected hooks.
 * A joined fetch goes through {@link AbstractRangeReader#readJoinedFetch}, the other fetches through the public
 * {@code readRange}, and both paths translate a 416 into 0 bytes read. The default hooks reproduce the
 * interface-default behavior exactly.
 */
class AbstractRangeReaderBatchTest {

    private static final int SOURCE_SIZE = 100_000;

    /**
     * Backend-style fake with configurable hooks: throws RangeNotSatisfiableException for a past-EOF offset and
     * truncates reads straddling EOF, like the cloud backends do. Records every backend read and the concurrency
     * high-water mark.
     */
    static class RecordingRangeReader extends AbstractRangeReader {
        final byte[] data = new byte[SOURCE_SIZE];
        final List<ByteRange> backendReads = Collections.synchronizedList(new ArrayList<>());
        final AtomicInteger active = new AtomicInteger();
        final AtomicInteger maxActive = new AtomicInteger();
        CoalescingPolicy policy = CoalescingPolicy.NONE;
        int maxConcurrent = 1;
        int minPiece = 1_000;

        RecordingRangeReader() {
            for (int i = 0; i < data.length; i++) {
                data[i] = (byte) (i % 251);
            }
        }

        @Override
        protected int readRangeNoFlip(long offset, int length, ByteBuffer target) {
            int current = active.incrementAndGet();
            maxActive.accumulateAndGet(current, Math::max);
            try {
                backendReads.add(new ByteRange(offset, length));
                if (offset >= data.length) {
                    throw new RangeNotSatisfiableException("offset " + offset + " is past EOF");
                }
                int available = (int) Math.min(length, data.length - offset);
                target.put(data, (int) offset, available);
                return available;
            } finally {
                active.decrementAndGet();
            }
        }

        @Override
        protected CoalescingPolicy coalescingPolicy() {
            return policy;
        }

        @Override
        protected int maxConcurrentFetches() {
            return maxConcurrent;
        }

        @Override
        protected int minPieceBytes() {
            return minPiece;
        }

        @Override
        public OptionalLong size() {
            return OptionalLong.of(data.length);
        }

        @Override
        public String getSourceIdentifier() {
            return "recording";
        }

        @Override
        public void close() {
            // nothing to release
        }
    }

    /** Writes joined fetches straight into their targets, as a backend overriding the hook does, and records them. */
    static class JoiningRangeReader extends RecordingRangeReader {
        final List<ByteRange> joinedFetches = Collections.synchronizedList(new ArrayList<>());

        @Override
        protected int readJoinedFetch(ByteRange range, FetchTargets targets) {
            joinedFetches.add(range);
            if (range.offset() >= data.length) {
                throw new RangeNotSatisfiableException("offset " + range.offset() + " is past EOF");
            }
            int available = (int) Math.min(range.length(), data.length - range.offset());
            targets.write(0, ByteBuffer.wrap(data), (int) range.offset(), available);
            return available;
        }
    }

    private final RecordingRangeReader reader = new RecordingRangeReader();

    private static List<RangeRequest> batchOf(long[][] ranges) {
        List<RangeRequest> requests = new ArrayList<>();
        for (long[] range : ranges) {
            requests.add(RangeRequest.of(range[0], (int) range[1], ByteBuffer.allocate((int) range[1])));
        }
        return requests;
    }

    private void assertMatchesSingleReads(List<RangeRequest> requests, int[] counts) {
        for (int i = 0; i < requests.size(); i++) {
            ByteBuffer expected = reader.readRange(requests.get(i).range()).flip();
            assertThat(counts[i]).as("bytes for entry " + i).isEqualTo(expected.remaining());
            assertThat(requests.get(i).target().duplicate().flip())
                    .as("content for entry " + i)
                    .isEqualTo(expected);
        }
    }

    @Test
    void defaultHooksReadEachRangeInRequestOrder() {
        List<RangeRequest> requests = batchOf(new long[][] {{500, 100}, {0, 100}, {500, 100}});

        int[] counts = counts(reader.readRanges(requests));

        assertThat(reader.backendReads)
                .containsExactly(ByteRange.of(500, 100), ByteRange.of(0, 100), ByteRange.of(500, 100));
        assertMatchesSingleReads(requests, counts);
    }

    @Test
    void pastEofEntriesTranslateToZeroThroughReadRange() {
        List<RangeRequest> requests = batchOf(new long[][] {{SOURCE_SIZE + 10, 10}, {SOURCE_SIZE - 25, 100}, {0, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertThat(counts).containsExactly(0, 25, 10);
    }

    @Test
    void zeroLengthEntriesAndEmptyBatches() {
        assertThat(reader.readRanges(List.of()).requests()).isZero();

        List<RangeRequest> requests = batchOf(new long[][] {{100, 0}, {200, 10}});
        int[] counts = counts(reader.readRanges(requests));

        assertThat(counts).containsExactly(0, 10);
        assertThat(reader.backendReads).containsExactly(ByteRange.of(200, 10));
    }

    @Test
    void malformedBatchesFailBeforeAnyBackendRead() {
        List<RangeRequest> withNull = new ArrayList<>();
        withNull.add(null);

        assertThatThrownBy(() -> reader.readRanges(withNull)).isInstanceOf(IllegalArgumentException.class);
        assertThat(reader.backendReads).isEmpty();
    }

    @Test
    void mergingPolicyCoalescesNearbyRangesIntoOneBackendRead() {
        reader.policy = new CoalescingPolicy(64, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{100, 20}, {150, 20}});

        BatchReadResult result = reader.readRanges(requests);

        assertThat(reader.backendReads).containsExactly(ByteRange.of(100, 70));
        assertMatchesSingleReads(requests, counts(result));
        assertThat(result.bytesRequested()).isEqualTo(40);
        assertThat(result.fetches()).isEqualTo(1);
        assertThat(result.bytesTransferred())
                .as("the merged fetch bridges the 30-byte gap")
                .isEqualTo(70);
        assertThat(result.bytesFromCache()).isZero();
    }

    @Test
    void defaultHooksReportOneFetchPerRangeAndNothingAmplified() {
        List<RangeRequest> requests = batchOf(new long[][] {{500, 100}, {0, 100}, {SOURCE_SIZE - 25, 100}, {10, 0}});

        BatchReadResult result = reader.readRanges(requests);

        assertThat(result.bytesRequested()).isEqualTo(300);
        assertThat(result.fetches()).isEqualTo(3);
        assertThat(result.bytesTransferred()).isEqualTo(225);
        assertThat(result.bytesFromCache()).isZero();
    }

    @Test
    void concurrencyCapIsHonored() {
        reader.policy = CoalescingPolicy.NONE;
        reader.maxConcurrent = 4;
        long[][] ranges = new long[10][];
        for (int i = 0; i < ranges.length; i++) {
            ranges[i] = new long[] {i * 9_000L, 400};
        }
        List<RangeRequest> requests = batchOf(ranges);

        int[] counts = counts(reader.readRanges(requests));

        assertThat(reader.maxActive.get()).isLessThanOrEqualTo(4);
        assertThat(reader.backendReads).hasSize(10);
        assertMatchesSingleReads(requests, counts);
    }

    @Test
    void largeRequestFillsTheSlots() {
        reader.policy = new CoalescingPolicy(0, 4096);
        reader.maxConcurrent = 3;
        List<RangeRequest> requests = batchOf(new long[][] {{100, 30_000}});

        BatchReadResult result = reader.readRanges(requests);

        assertThat(reader.backendReads)
                .containsExactlyInAnyOrder(
                        ByteRange.of(100, 10_000), ByteRange.of(10_100, 10_000), ByteRange.of(20_100, 10_000));
        assertThat(result.fetches()).isEqualTo(3);
        assertMatchesSingleReads(requests, counts(result));
    }

    @Test
    void oneSlotReadsALargeRequestWhole() {
        reader.policy = new CoalescingPolicy(0, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{100, 30_000}});

        BatchReadResult result = reader.readRanges(requests);

        assertThat(reader.backendReads).containsExactly(ByteRange.of(100, 30_000));
        assertMatchesSingleReads(requests, counts(result));
    }

    // the last two pieces start past the end of the object, and the backend refuses them
    @Test
    void splitRequestStopsAtEof() {
        reader.policy = new CoalescingPolicy(0, 4096);
        reader.maxConcurrent = 4;
        List<RangeRequest> requests = batchOf(new long[][] {{SOURCE_SIZE - 15_000, 40_000}});

        BatchReadResult result = reader.readRanges(requests);

        assertThat(counts(result)).containsExactly(15_000);
        assertThat(result.fetches()).isEqualTo(4);
        assertThat(result.bytesTransferred()).isEqualTo(15_000);
        assertMatchesSingleReads(requests, counts(result));
    }

    @Test
    void decoratorBatchOverridesAreUnaffected() throws IOException {
        ByteArrayRangeReader delegate = new ByteArrayRangeReader(new byte[] {1, 2, 3, 4, 5, 6, 7, 8});
        try (CachingRangeReader caching = CachingRangeReader.of(delegate)) {
            List<RangeRequest> requests = List.of(
                    RangeRequest.of(0, 4, ByteBuffer.allocate(4)), RangeRequest.of(4, 4, ByteBuffer.allocate(4)));

            int[] counts = counts(caching.readRanges(requests));

            assertThat(counts).containsExactly(4, 4);
            // The pure cache forwards its misses as one delegate batch. The in-memory delegate
            // additionally records every entry as a single read; only the batch log is asserted.
            assertThat(delegate.batchReads()).hasSize(1);
        }
    }

    @Test
    void joinedFetchGoesThroughTheHook() {
        JoiningRangeReader joining = new JoiningRangeReader();
        joining.policy = new CoalescingPolicy(0, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{100, 20}, {120, 20}, {140, 20}});

        BatchReadResult result = joining.readRanges(requests);

        assertThat(joining.joinedFetches).containsExactly(ByteRange.of(100, 60));
        assertThat(joining.backendReads).as("no read into scratch").isEmpty();
        assertMatchesSingleReads(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(1);
        assertThat(result.bytesTransferred()).isEqualTo(60);
    }

    @Test
    void joinedFetchBorrowsNoScratch() {
        JoiningRangeReader joining = new JoiningRangeReader();
        joining.policy = new CoalescingPolicy(0, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{100, 20}, {120, 20}});

        try (MockedStatic<ByteBufferPool> pool = mockStatic(ByteBufferPool.class, CALLS_REAL_METHODS)) {
            joining.readRanges(requests);

            pool.verify(() -> ByteBufferPool.heapBuffer(anyInt()), never());
        }
    }

    @Test
    void pastEofJoinedFetchReadsZero() {
        JoiningRangeReader joining = new JoiningRangeReader();
        joining.policy = new CoalescingPolicy(0, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{SOURCE_SIZE + 10, 10}, {SOURCE_SIZE + 20, 10}});

        int[] counts = counts(joining.readRanges(requests));

        assertThat(counts).containsExactly(0, 0);
        assertThat(requests.get(0).target().position()).isZero();
        assertThat(requests.get(1).target().position()).isZero();
        assertThat(joining.joinedFetches).containsExactly(ByteRange.of(SOURCE_SIZE + 10, 20));
    }

    @Test
    void defaultHookCopiesFromScratch() {
        reader.policy = new CoalescingPolicy(0, 4096);
        ByteBuffer heap = ByteBuffer.allocate(40);
        heap.position(7);
        ByteBuffer direct = ByteBuffer.allocateDirect(40);
        direct.position(3);
        List<RangeRequest> requests = List.of(RangeRequest.of(100, 20, heap), RangeRequest.of(120, 20, direct));

        int[] counts = counts(reader.readRanges(requests));

        assertThat(reader.backendReads).containsExactly(ByteRange.of(100, 40));
        assertThat(counts).containsExactly(20, 20);
        assertThat(heap.position()).isEqualTo(27);
        assertThat(direct.position()).isEqualTo(23);
        assertThat(heap.get(7)).isEqualTo(reader.data[100]);
        assertThat(direct.get(3)).isEqualTo(reader.data[120]);
    }

    @Test
    void defaultHookStopsAtEof() {
        reader.policy = new CoalescingPolicy(0, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{SOURCE_SIZE - 10, 20}, {SOURCE_SIZE + 10, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertThat(counts).containsExactly(10, 0);
        assertMatchesSingleReads(requests, counts);
    }

    @Test
    void defaultHookTranslatesPastEof() {
        reader.policy = new CoalescingPolicy(0, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{SOURCE_SIZE + 10, 10}, {SOURCE_SIZE + 20, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertThat(counts).containsExactly(0, 0);
        assertThat(reader.backendReads).containsExactly(ByteRange.of(SOURCE_SIZE + 10, 20));
    }

    @Test
    void overlappingRequestsSkipTheHook() {
        JoiningRangeReader joining = new JoiningRangeReader();
        joining.policy = new CoalescingPolicy(64, 4096);
        List<RangeRequest> requests = batchOf(new long[][] {{100, 50}, {120, 50}});

        int[] counts = counts(joining.readRanges(requests));

        assertThat(joining.joinedFetches).isEmpty();
        assertThat(joining.backendReads).containsExactly(ByteRange.of(100, 70));
        assertMatchesSingleReads(requests, counts);
    }
}
