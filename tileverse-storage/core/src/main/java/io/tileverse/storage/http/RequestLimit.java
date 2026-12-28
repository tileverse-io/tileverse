/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import io.tileverse.storage.TransientStorageException;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.jspecify.annotations.NullMarked;

/**
 * The limit of range requests in flight against one HTTP server. A request holds a {@link Permit} from just before it
 * is sent until its body has been read to the end or closed. Permits are given in order of arrival.
 *
 * <p>The limit exists for HTTP/2, where the requests share one connection. The JDK client fails a request above the
 * streams allowed by the server instead of waiting for a free one.
 *
 * <p>A wait for a permit fails when the server has sent no byte to any request for the stalled server timeout. A server
 * that is only busy keeps sending bytes, and the reads wait for it.
 *
 * <p>A thread must release its permit before it asks for another one. Threads holding permits while they wait for more
 * would block each other.
 */
@NullMarked
final class RequestLimit {

    /**
     * Reads of a body are frequent, and a write of the shared field for each of them would slow down parallel reads.
     */
    private static final long LAST_BYTE_PRECISION_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    private final String server;
    private final HttpClientSettings settings;
    private final long stallNanos;

    /**
     * Guards {@code waiting} and {@code available}. A virtual thread of Java 21 to 23 would block its carrier in a
     * synchronized block.
     */
    private final ReentrantLock lock = new ReentrantLock();

    private final Queue<CompletableFuture<Void>> waiting = new ArrayDeque<>();
    private int available;

    private volatile long lastByteNanos = System.nanoTime();

    /**
     * @param server the scheme, host and port of the server, quoted in failures
     * @param settings the number of requests in flight, and when the server counts as stalled
     */
    RequestLimit(String server, HttpClientSettings settings) {
        this.server = server;
        this.settings = settings;
        this.stallNanos = TimeUnit.NANOSECONDS.convert(settings.stalledServerTimeout());
        this.available = settings.maxConcurrency();
    }

    /**
     * Returns the permit to send one request, waiting for it when the limit is reached.
     *
     * @throws TransientStorageException if the server stalls during the wait
     * @throws InterruptedException if the thread is interrupted during the wait
     */
    Permit acquire() throws InterruptedException {
        CompletableFuture<Void> turn = new CompletableFuture<>();
        lock.lock();
        try {
            // nobody waits while a permit is free
            if (available > 0) {
                available--;
                return new Permit();
            }
            waiting.add(turn);
        } finally {
            lock.unlock();
        }
        awaitTurn(turn);
        return new Permit();
    }

    /** Returns once {@code turn} has its permit. The timeout starts again with each byte sent by the server. */
    private void awaitTurn(CompletableFuture<Void> turn) throws InterruptedException {
        long waitStart = System.nanoTime();
        boolean arrived = false;
        while (!arrived) {
            long nanosLeft = stallNanos - nanosWithoutBytes(waitStart);
            if (nanosLeft > 0) {
                arrived = arrivesWithin(nanosLeft, turn);
            } else if (withdraw(turn)) {
                throw stalled();
            } else {
                // the permit arrived together with the timeout
                arrived = true;
            }
        }
    }

    /** Returns the time since the last byte sent by the server, or since {@code waitStart} when that is later. */
    private long nanosWithoutBytes(long waitStart) {
        long lastByte = lastByteNanos;
        long now = System.nanoTime();
        return Math.min(now - waitStart, now - lastByte);
    }

    private boolean arrivesWithin(long nanos, CompletableFuture<Void> turn) throws InterruptedException {
        try {
            turn.get(nanos, TimeUnit.NANOSECONDS);
            return true;
        } catch (TimeoutException stillWaiting) {
            return false;
        } catch (InterruptedException interrupted) {
            if (!withdraw(turn)) {
                // the permit arrived together with the interrupt
                giveBack();
            }
            throw interrupted;
        } catch (ExecutionException impossible) {
            throw new IllegalStateException("A turn never fails", impossible);
        }
    }

    /** Leaves the queue. Returns false when the turn has left it already, with a permit. */
    private boolean withdraw(CompletableFuture<Void> turn) {
        lock.lock();
        try {
            return waiting.remove(turn);
        } finally {
            lock.unlock();
        }
    }

    /** Gives a permit to the first waiting request, or keeps it for the next one to come. */
    private void giveBack() {
        lock.lock();
        try {
            CompletableFuture<Void> next = waiting.poll();
            if (next == null) {
                available++;
            } else {
                next.complete(null);
            }
        } finally {
            lock.unlock();
        }
    }

    private TransientStorageException stalled() {
        Duration timeout = settings.stalledServerTimeout();
        int maxConcurrency = settings.maxConcurrency();
        return new TransientStorageException("No byte received from " + server + " for " + timeout
                + " while waiting for one of its requests in flight to end ("
                + HttpClientSettings.MAX_CONCURRENCY + "=" + maxConcurrency + ", "
                + HttpClientSettings.STALLED_SERVER_TIMEOUT + "=" + timeout + ")");
    }

    /** Tells that the server is alive. */
    void byteReceived() {
        long now = System.nanoTime();
        if (now - lastByteNanos >= LAST_BYTE_PRECISION_NANOS) {
            lastByteNanos = now;
        }
    }

    /** Returns the permits free at this moment, for tests. */
    int available() {
        lock.lock();
        try {
            return available;
        } finally {
            lock.unlock();
        }
    }

    /** Returns the requests waiting for a permit at this moment, for tests. */
    int waiting() {
        lock.lock();
        try {
            return waiting.size();
        } finally {
            lock.unlock();
        }
    }

    /** The right to have one request in flight. */
    final class Permit {

        private final AtomicBoolean released = new AtomicBoolean();

        /**
         * Sends {@code request} and returns its answer. The permit is released when the body of the answer ends or is
         * closed, and right away when the request fails. The caller must read the body to its end or close it, whatever
         * the status of the answer.
         */
        HttpResponse<InputStream> send(HttpClient client, HttpRequest request)
                throws IOException, InterruptedException {
            boolean answered = false;
            try {
                HttpResponse<InputStream> answer = client.send(request, BodyHandlers.ofInputStream());
                byteReceived();
                HttpResponse<InputStream> permitted = new PermittedResponse(answer, RequestLimit.this, this);
                answered = true;
                return permitted;
            } finally {
                if (!answered) {
                    release();
                }
            }
        }

        /** Gives the permit back. Further calls do nothing. */
        void release() {
            if (released.compareAndSet(false, true)) {
                giveBack();
            }
        }
    }
}
