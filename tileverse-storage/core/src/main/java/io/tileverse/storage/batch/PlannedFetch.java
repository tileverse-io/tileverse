/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static java.util.Objects.requireNonNull;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.RangeRequest;
import java.nio.ByteBuffer;
import java.util.List;

/**
 * One contiguous downstream fetch produced by {@link BatchPlanner}, together with the request slices it satisfies.
 *
 * <p>A fetch whose single slice covers its whole range is {@link #isDirect() direct}: the executing side reads it
 * straight into the caller's target, zero copy. A fetch of slices {@link #hasDisjointSlices() following one another}
 * writes the requests' bytes straight into their targets through {@link FetchTargets}. A fetch of overlapping or
 * repeated requests reads into scratch and {@link #scatter(ByteBuffer, int, List, int[]) scatters} the bytes into its
 * targets.
 *
 * <p>A large request may be cut into several fetches. Each of them is a {@link #isPiece() piece} of the request, and
 * holds nothing else.
 *
 * @param range the contiguous byte range to fetch downstream
 * @param slices where the fetched bytes land, one entry per satisfied request
 */
public record PlannedFetch(ByteRange range, List<Slice> slices) {

    /**
     * Maps one request, or one piece of a request, onto its position inside a fetch.
     *
     * @param requestIndex index of the satisfied request in the original batch
     * @param offsetInFetch offset of the slice's first byte relative to the fetch start
     * @param length the slice's length in bytes
     * @param offsetInRequest offset of the slice's first byte relative to the request start; 0 for a whole request
     * @param piece whether other fetches read the rest of the request. The first piece starts at offset 0 too, and only
     *     this mark tells it from a whole request
     */
    public record Slice(int requestIndex, int offsetInFetch, int length, int offsetInRequest, boolean piece) {

        /**
         * Maps a whole request onto its position inside a fetch.
         *
         * @param requestIndex index of the satisfied request in the original batch
         * @param offsetInFetch offset of the request's first byte relative to the fetch start
         * @param length the request's length in bytes
         */
        public Slice(int requestIndex, int offsetInFetch, int length) {
            this(requestIndex, offsetInFetch, length, 0, false);
        }
    }

    /**
     * Validates and defensively copies the slice list.
     *
     * @throws IllegalArgumentException if the fetch satisfies no request
     */
    public PlannedFetch {
        requireNonNull(range, "range cannot be null");
        slices = List.copyOf(slices);
        if (slices.isEmpty()) {
            throw new IllegalArgumentException("a fetch must satisfy at least one request");
        }
    }

    /**
     * Returns whether this fetch can read straight into its single requester's target. A piece of a request cannot,
     * because the pieces of a request share its target.
     *
     * @return true when the only slice is a whole request and covers the whole fetch range
     */
    public boolean isDirect() {
        if (slices.size() != 1 || isPiece()) {
            return false;
        }
        Slice only = slices.get(0);
        return only.offsetInFetch() == 0 && only.length() == range.length();
    }

    /**
     * Returns whether this fetch reads one piece of a large request. The other pieces are fetches of their own.
     *
     * @return true when the only slice is a piece
     */
    public boolean isPiece() {
        return slices.size() == 1 && slices.get(0).piece();
    }

    /**
     * Returns whether the slices follow one another without overlapping: each starts at or after the end of the slice
     * before it, as the slices of the planner's fetches do unless their requests overlap. A direct fetch passes.
     *
     * @return true when each byte of the fetch belongs to one slice at most, in ascending slice order
     */
    public boolean hasDisjointSlices() {
        int previousEnd = 0;
        for (Slice slice : slices) {
            if (slice.offsetInFetch() < previousEnd) {
                return false;
            }
            previousEnd = slice.offsetInFetch() + slice.length();
        }
        return true;
    }

    /**
     * Copies each slice's available bytes from the fetched data into its request target and records the byte count.
     *
     * <p>{@code fetched} holds the fetch result in positions {@code [0, bytesRead)} and is read with absolute slices;
     * its position never moves and a read-only buffer works. A short fetch (EOF inside the fetch range) truncates or
     * zeroes the slices past the read end, preserving the per-entry EOF contract of
     * {@link io.tileverse.storage.RangeReader#readRanges}. Targets are written at their current position, advancing it
     * by the copied count.
     *
     * @param fetched the fetch result, data in positions 0 to bytesRead
     * @param bytesRead the number of bytes actually fetched
     * @param requests the original batch the slice indices point into
     * @param counts per-request byte counts, written at each slice's request index
     */
    public void scatter(ByteBuffer fetched, int bytesRead, List<RangeRequest> requests, int[] counts) {
        for (Slice slice : slices) {
            int available = Math.min(slice.length(), Math.max(0, bytesRead - slice.offsetInFetch()));
            if (available > 0) {
                ByteBuffer source = fetched.slice(slice.offsetInFetch(), available);
                requests.get(slice.requestIndex()).target().put(source);
            }
            counts[slice.requestIndex()] = available;
        }
    }
}
