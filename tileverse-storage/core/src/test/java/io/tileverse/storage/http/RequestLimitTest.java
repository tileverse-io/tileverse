/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import io.tileverse.storage.TransientStorageException;
import io.tileverse.storage.http.RequestLimit.Permit;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

class RequestLimitTest {

    private static final String SERVER = "http://tiles.test:80";
    private static final Duration STALL = Duration.ofMillis(500);

    /** A timeout for the tests without a stalled server. */
    private static final Duration NO_STALL = Duration.ofSeconds(30);

    @Test
    void permitsAreGivenInOrder() throws Exception {
        RequestLimit limit = limitOf(1, NO_STALL);
        Permit held = limit.acquire();
        List<Waiter> waiters = List.of(Waiter.queuedOn(limit), Waiter.queuedOn(limit), Waiter.queuedOn(limit));

        for (int next = 0; next < waiters.size(); next++) {
            held.release();
            held = waiters.get(next).permit();

            assertThat(limit.waiting()).as("waiters left").isEqualTo(waiters.size() - next - 1);
        }
        held.release();
        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    void stalledServerFailsTheWait() throws InterruptedException {
        RequestLimit limit = limitOf(1, STALL);
        Permit held = limit.acquire();

        assertThatThrownBy(limit::acquire)
                .isInstanceOf(TransientStorageException.class)
                .hasMessageContaining(SERVER)
                .hasMessageContaining("io.tileverse.storage.http-client.max-concurrency=1")
                .hasMessageContaining("io.tileverse.storage.http-client.stalled-server-timeout=PT0.5S");

        assertThat(limit.waiting()).isZero();
        held.release();
        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    @SuppressWarnings("java:S2925") // the bytes arrive at the pace of a server
    void busyServerFailsNoWait() throws Exception {
        RequestLimit limit = limitOf(1, STALL);
        Permit held = limit.acquire();
        Waiter waiter = Waiter.queuedOn(limit);

        long busyUntil = System.nanoTime() + STALL.multipliedBy(3).toNanos();
        while (System.nanoTime() - busyUntil < 0) {
            limit.byteReceived();
            Thread.sleep(20);
        }
        held.release();

        waiter.permit().release();
        assertThat(limit.available()).isEqualTo(1);
    }

    // a server without requests sends no bytes, and that is no stall
    @Test
    @SuppressWarnings("java:S2925") // the idle time must pass
    void burstAfterIdleTimeWaits() throws Exception {
        RequestLimit limit = limitOf(1, Duration.ofSeconds(1));
        Thread.sleep(1200);
        Permit held = limit.acquire();
        Waiter waiter = Waiter.queuedOn(limit);

        Thread.sleep(300);
        assertThat(limit.waiting()).isEqualTo(1);
        held.release();

        waiter.permit().release();
        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    void interruptEndsTheWait() throws Exception {
        RequestLimit limit = limitOf(1, NO_STALL);
        Permit held = limit.acquire();
        Waiter waiter = Waiter.queuedOn(limit);

        waiter.interrupt();

        assertThat(waiter.failure()).isInstanceOf(InterruptedException.class);
        assertThat(limit.waiting()).isZero();
        held.release();
        assertThat(limit.available()).isEqualTo(1);
    }

    // timeouts and interrupts race with the permits given to the same waits
    @Test
    void abandonedWaitsKeepThePermits() throws InterruptedException {
        RequestLimit limit = limitOf(2, Duration.ofMillis(1));
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < 16; i++) {
            Thread thread = new Thread(() -> takeAndReleasePermits(limit, 200), "request-limit-test-" + i);
            thread.start();
            threads.add(thread);
        }

        interruptUntilDone(threads);

        assertThat(limit.available()).isEqualTo(2);
        assertThat(limit.waiting()).isZero();
    }

    private static void takeAndReleasePermits(RequestLimit limit, int times) {
        for (int i = 0; i < times; i++) {
            try {
                Permit permit = limit.acquire();
                LockSupport.parkNanos(300_000);
                permit.release();
            } catch (InterruptedException | TransientStorageException abandoned) {
                // the wait ended without a permit
            }
        }
    }

    private static void interruptUntilDone(List<Thread> threads) throws InterruptedException {
        for (Thread thread : threads) {
            while (thread.isAlive()) {
                threads.forEach(Thread::interrupt);
                thread.join(1);
            }
        }
    }

    @Test
    void releasingTwiceGivesOnePermit() throws InterruptedException {
        RequestLimit limit = limitOf(1, NO_STALL);
        Permit permit = limit.acquire();

        permit.release();
        permit.release();

        assertThat(limit.available()).isEqualTo(1);
    }

    private static RequestLimit limitOf(int maxConcurrency, Duration stalledServerTimeout) {
        return new RequestLimit(SERVER, new HttpClientSettings(maxConcurrency, stalledServerTimeout));
    }

    /** A thread waiting for a permit. */
    private static final class Waiter {

        private final FutureTask<Permit> wait;
        private final Thread thread;

        private Waiter(RequestLimit limit) {
            this.wait = new FutureTask<>(limit::acquire);
            this.thread = new Thread(wait, "request-limit-test-waiter");
            this.thread.setDaemon(true);
        }

        /** Returns a waiter standing last in the queue of {@code limit}. */
        static Waiter queuedOn(RequestLimit limit) {
            int ahead = limit.waiting();
            Waiter waiter = new Waiter(limit);
            waiter.thread.start();
            await().until(() -> limit.waiting() == ahead + 1);
            return waiter;
        }

        void interrupt() {
            thread.interrupt();
        }

        Permit permit() throws InterruptedException, ExecutionException, TimeoutException {
            return wait.get(10, TimeUnit.SECONDS);
        }

        Throwable failure() throws InterruptedException, TimeoutException {
            try {
                Permit permit = permit();
                throw new AssertionError("the wait returned " + permit);
            } catch (ExecutionException failed) {
                return failed.getCause();
            }
        }
    }
}
