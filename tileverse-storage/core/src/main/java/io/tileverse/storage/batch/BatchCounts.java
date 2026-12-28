/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static java.util.Objects.requireNonNull;

import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.batch.PlannedFetch.Slice;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * The bytes read per request of a batch, collected while its fetches run.
 *
 * <p>A request read by one fetch gets its count, and its target moves, when that fetch ends. A split request has to
 * wait for the end of the batch. Its pieces find their place in the target from the position of the target, and they
 * start at different moments: if the position moved in between, the next piece would land in the wrong place.
 *
 * <p>The count of a split request is the bytes read without interruption from its start. A piece after a short one may
 * have read bytes, for example if the object grew in the meantime. They do not count.
 */
public final class BatchCounts {

    private record ReadPiece(int requestIndex, int offsetInRequest, int bytesRead) {}

    private static final Comparator<ReadPiece> BY_REQUEST_THEN_OFFSET =
            Comparator.comparingInt(ReadPiece::requestIndex).thenComparingInt(ReadPiece::offsetInRequest);

    private final List<RangeRequest> requests;
    private final int[] perRequest;
    private final Queue<ReadPiece> pieces = new ConcurrentLinkedQueue<>();
    private boolean settled;

    private BatchCounts(List<RangeRequest> requests) {
        this.requests = requests;
        this.perRequest = new int[requests.size()];
    }

    /**
     * Creates the counts of a batch, 0 for each request.
     *
     * @param requests the whole validated batch
     * @return the counts to fill
     */
    public static BatchCounts of(List<RangeRequest> requests) {
        requireNonNull(requests, "requests cannot be null");
        return new BatchCounts(requests);
    }

    /**
     * Returns the count of each request, in request order. This is the live array, for {@link FetchTargets#settle} and
     * {@link PlannedFetch#scatter} to write into. The entry of a split request is 0 until {@link #settle()}.
     *
     * @return the array of the counts, not a copy
     */
    public int[] perRequest() {
        return perRequest;
    }

    /**
     * Notes the bytes read by a piece of a split request. Any other fetch is ignored, because its counts go straight
     * into {@link #perRequest()}. Fetches running at the same time may call this method. A count added after
     * {@link #settle()} is lost.
     *
     * @param fetch a fetch that ended without a failure
     * @param bytesRead how many bytes of the fetch were read from its start
     */
    public void add(PlannedFetch fetch, int bytesRead) {
        if (fetch.isPiece()) {
            Slice slice = fetch.slices().get(0);
            pieces.add(new ReadPiece(slice.requestIndex(), slice.offsetInRequest(), bytesRead));
        }
    }

    /**
     * Counts the bytes of the split requests and advances the positions of their targets. Call it once, when all the
     * fetches of the batch have ended. Do not call it after a failed fetch: the positions then stay where they were.
     *
     * @return the array of {@link #perRequest()}, complete
     * @throws IllegalStateException if the counts are settled already: the positions would advance twice
     */
    public int[] settle() {
        if (settled) {
            throw new IllegalStateException("the counts of this batch are settled already");
        }
        settled = true;
        Set<Integer> splitRequests = new HashSet<>();
        for (ReadPiece piece : piecesInOrder()) {
            splitRequests.add(piece.requestIndex());
            countUnlessAfterAHole(piece);
        }
        splitRequests.forEach(this::advanceTarget);
        return perRequest;
    }

    private List<ReadPiece> piecesInOrder() {
        List<ReadPiece> ordered = new ArrayList<>(pieces);
        ordered.sort(BY_REQUEST_THEN_OFFSET);
        return ordered;
    }

    private void countUnlessAfterAHole(ReadPiece piece) {
        int countSoFar = perRequest[piece.requestIndex()];
        if (countSoFar == piece.offsetInRequest()) {
            perRequest[piece.requestIndex()] = countSoFar + piece.bytesRead();
        }
    }

    private void advanceTarget(int requestIndex) {
        ByteBuffer target = requests.get(requestIndex).target();
        target.position(target.position() + perRequest[requestIndex]);
    }
}
