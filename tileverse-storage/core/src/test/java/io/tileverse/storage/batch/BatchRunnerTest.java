/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static io.tileverse.storage.RangeReaderTestSupport.counts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.StorageException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

class BatchRunnerTest {

    private static final int SOURCE_SIZE = 100_000;
    private final byte[] source = new byte[SOURCE_SIZE];
    private final List<ByteRange> fetchLog = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger active = new AtomicInteger();
    private final AtomicInteger maxActive = new AtomicInteger();

    /** In-memory FetchReader with real EOF semantics, recording every fetch and the concurrency high-water mark. */
    private final FetchReader reader = (range, target) -> {
        int current = active.incrementAndGet();
        maxActive.accumulateAndGet(current, Math::max);
        try {
            fetchLog.add(range);
            if (range.offset() >= SOURCE_SIZE) {
                return 0;
            }
            int available = (int) Math.min(range.length(), SOURCE_SIZE - range.offset());
            target.put(source, (int) range.offset(), available);
            return available;
        } finally {
            active.decrementAndGet();
        }
    };

    private static final Supplier<Executor> FORBIDDEN_EXECUTOR = () -> {
        throw new AssertionError("the executor must not be resolved for sequential plans");
    };

    /** Records the joined fetches and writes them through their targets, as a backend writing straight into them. */
    private final class JoinedRecorder implements FetchReader {
        final List<ByteRange> joined = Collections.synchronizedList(new ArrayList<>());

        @Override
        public int read(ByteRange range, ByteBuffer target) {
            return reader.read(range, target);
        }

        @Override
        public int readJoined(ByteRange range, FetchTargets targets) {
            joined.add(range);
            int available = (int) Math.max(0, Math.min(range.length(), SOURCE_SIZE - range.offset()));
            if (available > 0) {
                targets.write(0, ByteBuffer.wrap(source), (int) range.offset(), available);
            }
            return available;
        }
    }

    @BeforeEach
    void fillSource() {
        for (int i = 0; i < SOURCE_SIZE; i++) {
            source[i] = (byte) (i % 251);
        }
    }

    private static List<RangeRequest> requests(long[][] ranges) {
        List<RangeRequest> requests = new ArrayList<>();
        for (long[] range : ranges) {
            requests.add(RangeRequest.of(range[0], (int) range[1], ByteBuffer.allocate((int) range[1])));
        }
        return requests;
    }

    private void assertContents(List<RangeRequest> requests, int[] counts) {
        for (int i = 0; i < requests.size(); i++) {
            RangeRequest request = requests.get(i);
            long offset = request.range().offset();
            int expected = (int) Math.max(0, Math.min(request.range().length(), SOURCE_SIZE - offset));
            assertThat(counts[i]).as("bytes for entry " + i).isEqualTo(expected);
            ByteBuffer target = request.target().duplicate().flip();
            assertThat(target.remaining()).isEqualTo(expected);
            for (int b = 0; b < expected; b++) {
                assertThat(target.get(b)).as("byte " + b + " of entry " + i).isEqualTo(source[(int) offset + b]);
            }
        }
    }

    @Test
    void capOfOneRunsSequentiallyWithoutTheExecutor() {
        List<RangeRequest> batch = requests(new long[][] {{0, 100}, {50_000, 200}, {99_990, 50}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);

        int[] counts = counts(BatchRunner.run(batch, fetches, reader, 1, FORBIDDEN_EXECUTOR));

        assertContents(batch, counts);
        assertThat(fetchLog).containsExactly(ByteRange.of(0, 100), ByteRange.of(50_000, 200), ByteRange.of(99_990, 50));
    }

    @Test
    void singleFetchPlanNeverResolvesTheExecutor() {
        List<RangeRequest> batch = requests(new long[][] {{10, 100}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);

        int[] counts = counts(BatchRunner.run(batch, fetches, reader, 8, FORBIDDEN_EXECUTOR));

        assertContents(batch, counts);
    }

    @Test
    void directFetchWritesTheCallerTarget() {
        List<RangeRequest> batch = requests(new long[][] {{0, 64}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        List<ByteBuffer> seenTargets = Collections.synchronizedList(new ArrayList<>());
        FetchReader spying = (range, target) -> {
            seenTargets.add(target);
            return reader.read(range, target);
        };

        BatchRunner.run(batch, fetches, spying, 1, FORBIDDEN_EXECUTOR);

        assertThat(seenTargets).containsExactly(batch.get(0).target());
    }

    @Test
    void joinedFetchGoesToReadJoined() {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {20, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(64, 1024));
        assertThat(fetches).hasSize(1);
        JoinedRecorder joining = new JoinedRecorder();

        int[] counts = counts(BatchRunner.run(batch, fetches, joining, 1, FORBIDDEN_EXECUTOR));

        assertContents(batch, counts);
        assertThat(joining.joined).containsExactly(ByteRange.of(0, 30));
        assertThat(fetchLog).as("no read into scratch").isEmpty();
    }

    @Test
    void defaultReadJoinedCopiesScratch() {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {20, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(64, 1024));

        int[] counts = counts(BatchRunner.run(batch, fetches, reader, 1, FORBIDDEN_EXECUTOR));

        assertContents(batch, counts);
        assertThat(fetchLog).containsExactly(ByteRange.of(0, 30));
    }

    @Test
    void overlappingFetchScatters() {
        List<RangeRequest> batch = requests(new long[][] {{0, 20}, {10, 20}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(64, 1024));
        JoinedRecorder joining = new JoinedRecorder();

        int[] counts = counts(BatchRunner.run(batch, fetches, joining, 1, FORBIDDEN_EXECUTOR));

        assertContents(batch, counts);
        assertThat(joining.joined).isEmpty();
        assertThat(fetchLog).containsExactly(ByteRange.of(0, 30));
    }

    @Test
    void joinedFetchSettlesAShortRead() {
        List<RangeRequest> batch = requests(new long[][] {{99_990, 10}, {100_000, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(0, 4096));
        JoinedRecorder joining = new JoinedRecorder();

        BatchReadResult result = BatchRunner.run(batch, fetches, joining, 1, FORBIDDEN_EXECUTOR);

        assertThat(counts(result)).containsExactly(10, 0);
        assertContents(batch, counts(result));
        assertThat(result.bytesTransferred()).isEqualTo(10);
    }

    @Test
    void resultCountsTheFetchesAndTheBytesTheyReadGapsIncluded() {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {20, 10}, {5_000, 100}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(64, 1024));
        assertThat(fetches).hasSize(2);

        BatchReadResult result = BatchRunner.run(batch, fetches, reader, 1, FORBIDDEN_EXECUTOR);

        assertThat(result.bytesRequested()).isEqualTo(120);
        assertThat(result.fetches()).isEqualTo(2);
        assertThat(result.bytesTransferred())
                .as("requested bytes plus the 10-byte gap")
                .isEqualTo(130);
        assertThat(result.bytesFromCache()).isZero();
    }

    @Test
    void resultTransfersOnlyWhatAShortFetchRead() {
        List<RangeRequest> batch = requests(new long[][] {{99_990, 10}, {100_010, 10}, {200_000, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(200, 4096));
        assertThat(fetches).hasSize(2);

        BatchReadResult result = BatchRunner.run(batch, fetches, reader, 1, FORBIDDEN_EXECUTOR);

        assertThat(result.fetches()).isEqualTo(2);
        assertThat(result.bytesTransferred())
                .as("the merged fetch stops at EOF, the last one reads nothing")
                .isEqualTo(10);
    }

    // the counts of the other requests belong to the caller
    @Test
    void runFetchesReadsPartOfABatch() {
        List<RangeRequest> batch = requests(new long[][] {{0, 100}, {50_000, 200}, {99_990, 50}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        List<PlannedFetch> lastTwo = fetches.subList(1, 3);
        int[] counts = {42, 0, 0};

        long transferred = BatchRunner.runFetches(batch, lastTwo, reader, 1, FORBIDDEN_EXECUTOR, counts);

        assertThat(transferred).isEqualTo(210);
        assertThat(counts).containsExactly(42, 200, 10);
        assertThat(fetchLog).containsExactly(ByteRange.of(50_000, 200), ByteRange.of(99_990, 50));
    }

    @Test
    void shortFetchClampsItsSlices() {
        List<RangeRequest> batch = requests(new long[][] {{99_990, 10}, {100_010, 10}, {100_100, 5}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, new CoalescingPolicy(200, 4096));
        assertThat(fetches).hasSize(1);

        int[] counts = counts(BatchRunner.run(batch, fetches, reader, 1, FORBIDDEN_EXECUTOR));

        assertThat(counts).containsExactly(10, 0, 0);
        assertContents(batch, counts);
    }

    @Test
    void concurrentWorkersHonorTheCapAndProduceCorrectResults() {
        long[][] ranges = new long[12][];
        for (int i = 0; i < ranges.length; i++) {
            ranges[i] = new long[] {i * 8_000L, 500};
        }
        List<RangeRequest> batch = requests(ranges);
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        ExecutorService executor = Executors.newFixedThreadPool(4);
        try {
            int[] counts = counts(BatchRunner.run(batch, fetches, reader, 3, () -> executor));

            assertContents(batch, counts);
            assertThat(maxActive.get()).isLessThanOrEqualTo(3);
            assertThat(fetchLog).hasSize(12);
        } finally {
            executor.shutdownNow();
        }
    }

    // The shared pool may be busy with other batches when the calling thread has already run every fetch
    @Test
    void queuedHelperIsNotAwaited() throws Exception {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {1_000, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        CountDownLatch releasePool = new CountDownLatch(1);
        ExecutorService busyPool = Executors.newSingleThreadExecutor();
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            busyPool.execute(() -> awaitQuietly(releasePool));
            Future<BatchReadResult> call = caller.submit(() -> BatchRunner.run(batch, fetches, reader, 2, () -> busyPool));

            assertContents(batch, counts(call.get(2, TimeUnit.SECONDS)));

            releasePool.countDown();
            busyPool.shutdown();
            assertThat(busyPool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fetchLog)
                    .as("the helper retired while queued runs no fetch")
                    .hasSize(2);
        } finally {
            releasePool.countDown();
            caller.shutdownNow();
            busyPool.shutdownNow();
        }
    }

    @Test
    void firstFailureIsRethrownAfterTheRestDrain() {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {1_000, 10}, {2_000, 10}, {3_000, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        StorageException boom = new StorageException("fetch 1 failed");
        FetchReader failing = (range, target) -> {
            if (range.offset() == 1_000) {
                throw boom;
            }
            return reader.read(range, target);
        };
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            assertThatThrownBy(() -> BatchRunner.run(batch, fetches, failing, 2, () -> executor))
                    .isSameAs(boom);
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * The target contract of {@link io.tileverse.storage.RangeReader#readRanges}: once the call returns or throws, no
     * thread is still writing a target. A failure is therefore reported only after the fetch still running on another
     * worker has completed.
     */
    @Test
    void aFailureIsThrownOnlyAfterTheFetchesInFlightCompleted() throws Exception {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {1_000, 10}, {2_000, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        CountDownLatch slowFetchStarted = new CountDownLatch(1);
        CountDownLatch failureThrown = new CountDownLatch(1);
        CountDownLatch releaseSlowFetch = new CountDownLatch(1);
        AtomicBoolean slowFetchWriting = new AtomicBoolean();
        FetchReader failingBesideASlowFetch = (range, target) -> {
            if (range.offset() == 0) {
                slowFetchWriting.set(true);
                slowFetchStarted.countDown();
                awaitQuietly(releaseSlowFetch);
                int read = reader.read(range, target);
                slowFetchWriting.set(false);
                return read;
            }
            awaitQuietly(slowFetchStarted);
            failureThrown.countDown();
            throw new StorageException("fetch at " + range.offset() + " failed");
        };
        ExecutorService workers = Executors.newFixedThreadPool(2);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<?> call =
                    caller.submit(() -> BatchRunner.run(batch, fetches, failingBesideASlowFetch, 2, () -> workers));
            assertThat(failureThrown.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(call.isDone())
                    .as("the call waits for the fetch in flight")
                    .isFalse();

            releaseSlowFetch.countDown();

            assertThatThrownBy(() -> call.get(5, TimeUnit.SECONDS)).hasCauseInstanceOf(StorageException.class);
            assertThat(slowFetchWriting)
                    .as("no fetch writes a target after the call threw")
                    .isFalse();
        } finally {
            caller.shutdownNow();
            workers.shutdownNow();
        }
    }

    /**
     * An {@link Error} such as an exhausted heap follows the target contract too: the call waits for the fetches in
     * flight on other workers, and no fetch starts after the call threw.
     */
    @Test
    void anErrorOnTheCallingThreadIsThrownOnlyAfterTheFetchesInFlightCompleted() throws Exception {
        List<RangeRequest> batch = eightSeparateRanges();
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        int helpers = 3;
        OutOfMemoryError heapExhausted = new OutOfMemoryError("Java heap space");
        AtomicReference<Thread> callingThread = new AtomicReference<>();
        CountDownLatch helpersInsideAFetch = new CountDownLatch(helpers);
        CountDownLatch errorThrown = new CountDownLatch(1);
        CountDownLatch releaseHelpers = new CountDownLatch(1);
        AtomicInteger helperFetchesStarted = new AtomicInteger();
        AtomicInteger helperFetchesStartedWhenTheCallEnded = new AtomicInteger(-1);
        FetchReader failingOnTheCallingThread = (range, target) -> {
            if (Thread.currentThread() == callingThread.get()) {
                awaitQuietly(helpersInsideAFetch);
                errorThrown.countDown();
                throw heapExhausted;
            }
            helperFetchesStarted.incrementAndGet();
            helpersInsideAFetch.countDown();
            awaitQuietly(releaseHelpers);
            return reader.read(range, target);
        };
        ExecutorService workers = Executors.newFixedThreadPool(helpers);
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<BatchReadResult> call = caller.submit(() -> {
                callingThread.set(Thread.currentThread());
                try {
                    return BatchRunner.run(batch, fetches, failingOnTheCallingThread, helpers + 1, () -> workers);
                } finally {
                    helperFetchesStartedWhenTheCallEnded.set(helperFetchesStarted.get());
                }
            });
            assertThat(errorThrown.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> call.get(200, TimeUnit.MILLISECONDS))
                    .as("the call waits for the fetches in flight")
                    .isInstanceOf(TimeoutException.class);

            releaseHelpers.countDown();

            assertThatThrownBy(() -> call.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isSameAs(heapExhausted);
            workers.shutdown();
            assertThat(workers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(helperFetchesStarted)
                    .as("no fetch starts after the call threw")
                    .hasValue(helperFetchesStartedWhenTheCallEnded.get());
        } finally {
            caller.shutdownNow();
            workers.shutdownNow();
        }
    }

    @Test
    void anErrorOnAnotherWorkerIsRethrownUnchanged() {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}, {1_000, 10}, {2_000, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        Thread callingThread = Thread.currentThread();
        OutOfMemoryError heapExhausted = new OutOfMemoryError("Java heap space");
        CountDownLatch helperFailed = new CountDownLatch(1);
        FetchReader failingOnAHelper = (range, target) -> {
            if (Thread.currentThread() == callingThread) {
                awaitQuietly(helperFailed);
                return reader.read(range, target);
            }
            helperFailed.countDown();
            throw heapExhausted;
        };
        ExecutorService helper = Executors.newSingleThreadExecutor();
        try {
            assertThatThrownBy(() -> BatchRunner.run(batch, fetches, failingOnAHelper, 2, () -> helper))
                    .isSameAs(heapExhausted);
        } finally {
            helper.shutdownNow();
        }
    }

    /**
     * An executor may fail to start a worker, for example when no native thread is left. The workers already started
     * follow the target contract: the call waits for their fetch in flight, they start no further fetch, and the
     * calling thread runs none.
     */
    @Test
    @Timeout(10)
    void aFailureToStartAWorkerIsThrownOnlyAfterTheStartedWorkerStopped() throws Exception {
        List<RangeRequest> batch = eightSeparateRanges();
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        int helpers = 3;
        OutOfMemoryError noThreadLeft = new OutOfMemoryError("unable to create native thread");
        AtomicReference<Thread> callingThread = new AtomicReference<>();
        CountDownLatch startedWorkerInsideAFetch = new CountDownLatch(1);
        CountDownLatch releaseStartedWorker = new CountDownLatch(1);
        AtomicInteger fetchesOnTheCallingThread = new AtomicInteger();
        AtomicInteger fetchesOnTheStartedWorker = new AtomicInteger();
        FetchReader blockingOnTheStartedWorker = (range, target) -> {
            if (Thread.currentThread() == callingThread.get()) {
                fetchesOnTheCallingThread.incrementAndGet();
                return reader.read(range, target);
            }
            fetchesOnTheStartedWorker.incrementAndGet();
            startedWorkerInsideAFetch.countDown();
            awaitQuietly(releaseStartedWorker);
            return reader.read(range, target);
        };
        ExecutorService workers = Executors.newSingleThreadExecutor();
        AtomicInteger submissions = new AtomicInteger();
        Executor failingOnTheSecondWorker = command -> {
            if (submissions.incrementAndGet() == 2) {
                awaitQuietly(startedWorkerInsideAFetch);
                throw noThreadLeft;
            }
            workers.execute(command);
        };
        ExecutorService caller = Executors.newSingleThreadExecutor();
        try {
            Future<BatchReadResult> call = caller.submit(() -> {
                callingThread.set(Thread.currentThread());
                return BatchRunner.run(
                        batch, fetches, blockingOnTheStartedWorker, helpers + 1, () -> failingOnTheSecondWorker);
            });
            assertThat(startedWorkerInsideAFetch.await(5, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> call.get(200, TimeUnit.MILLISECONDS))
                    .as("the call waits for the fetch in flight on the started worker")
                    .isInstanceOf(TimeoutException.class);

            releaseStartedWorker.countDown();

            assertThatThrownBy(() -> call.get(5, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause()
                    .isSameAs(noThreadLeft);
            workers.shutdown();
            assertThat(workers.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
            assertThat(fetchesOnTheStartedWorker)
                    .as("the started worker stops after its fetch in flight")
                    .hasValue(1);
            assertThat(fetchesOnTheCallingThread)
                    .as("the calling thread runs no fetch")
                    .hasValue(0);
        } finally {
            caller.shutdownNow();
            workers.shutdownNow();
        }
    }

    /** Eight ten-byte requests, one fetch each without coalescing. */
    private static List<RangeRequest> eightSeparateRanges() {
        return requests(new long[][] {
            {0, 10}, {1_000, 10}, {2_000, 10}, {3_000, 10}, {4_000, 10}, {5_000, 10}, {6_000, 10}, {7_000, 10}
        });
    }

    private static void awaitQuietly(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("latch not released in time");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    @Test
    void sequentialFailurePropagates() {
        List<RangeRequest> batch = requests(new long[][] {{0, 10}});
        List<PlannedFetch> fetches = BatchPlanner.plan(batch, CoalescingPolicy.NONE);
        FetchReader failing = (range, target) -> {
            throw new StorageException("boom");
        };

        assertThatThrownBy(() -> BatchRunner.run(batch, fetches, failing, 1, FORBIDDEN_EXECUTOR))
                .isInstanceOf(StorageException.class);
    }

    @Test
    void invalidCapIsRejected() {
        List<RangeRequest> emptyRequests = List.of();
        List<PlannedFetch> emptyFetches = List.of();

        assertThatThrownBy(() -> BatchRunner.run(emptyRequests, emptyFetches, reader, 0, FORBIDDEN_EXECUTOR))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
