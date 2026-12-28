/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static java.util.Objects.requireNonNull;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.batch.PlannedFetch.Slice;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/**
 * Pure planning: turns a validated batch of range requests into the fetches worth issuing downstream, merging requests
 * whose gap costs less than a round trip under the given {@link CoalescingPolicy}.
 *
 * <p>Zero-length requests never reach a fetch; their result entries stay 0. With {@link CoalescingPolicy#NONE} every
 * non-empty request becomes its own direct fetch in request order. Under a merging policy, requests are sorted by
 * offset with an explicit index-tagged comparator ({@link ByteRange#compareTo} orders by offset only and is
 * inconsistent with equals; it plays no part here), and a request joins the current fetch when its gap from the fetch
 * end is at most {@link CoalescingPolicy#maxGapBytes()} (overlapping and duplicate ranges have negative gaps and always
 * qualify) and the merged fetch stays within {@link CoalescingPolicy#maxFetchBytes()}. A fetch always accepts its first
 * request, even one longer than the cap. It accepts no other request then.
 *
 * <p>The planner then cuts the fetches longer than the cap into contiguous pieces, to read them at the same time. A
 * piece has at least the bytes of the batch divided by its slots, the fetches in flight at once. The slots are then
 * filled by weight: a large request is cut even if many small fetches travel with it, and large requests filling the
 * slots by themselves stay whole. A piece also has a minimum length, because it costs a round trip.
 *
 * <p>Fetches come back in ascending offset order (request order when merging is disabled). The pieces of a fetch take
 * its place, in ascending order. The pieces of two overlapping large requests are not in ascending order of offset: the
 * pieces of the first request come first. Worst-case amplification is the requested bytes plus the merged gaps, never
 * more than {@code maxFetchBytes} per merged fetch.
 *
 * <p>The planner performs no I/O and never touches request targets.
 */
public final class BatchPlanner {

    private BatchPlanner() {}

    private record IndexedRange(int index, ByteRange range) {}

    private static final Comparator<IndexedRange> BY_OFFSET_THEN_INDEX = Comparator.comparingLong(
                    (IndexedRange tagged) -> tagged.range().offset())
            .thenComparingInt(IndexedRange::index);

    /**
     * Plans the downstream fetches for a validated batch, and cuts the fetches longer than the fetch cap into pieces.
     *
     * @param requests the batch, already validated by {@link RangeRequest#validate(List)}
     * @param policy the merge policy
     * @param slots how many fetches of the batch may run at once, at least 1; {@link Integer#MAX_VALUE} for no bound
     * @param minPieceBytes shortest piece worth a request of its own, in bytes; positive
     * @return the planned fetches and the piece length used to cut them
     * @throws IllegalArgumentException if {@code slots} or {@code minPieceBytes} is not positive
     */
    public static BatchPlan plan(List<RangeRequest> requests, CoalescingPolicy policy, int slots, int minPieceBytes) {
        requireNonNull(requests, "requests cannot be null");
        requireNonNull(policy, "policy cannot be null");
        requirePositive(slots, "slots");
        requirePositive(minPieceBytes, "minPieceBytes");
        List<PlannedFetch> whole = wholeFetches(requests, policy);
        long pieceTarget = pieceTarget(whole, slots, minPieceBytes);
        List<PlannedFetch> fetches = split(whole, policy.maxFetchBytes(), pieceTarget);
        return new BatchPlan(fetches, pieceTarget);
    }

    private static void requirePositive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive: " + value);
        }
    }

    /** Merges the requests as told by the policy, without cutting the large ones. */
    private static List<PlannedFetch> wholeFetches(List<RangeRequest> requests, CoalescingPolicy policy) {
        List<IndexedRange> ranges = nonEmptyRanges(requests);
        if (ranges.isEmpty()) {
            return List.of();
        }
        if (policy.maxGapBytes() < 0) {
            return directFetches(ranges);
        }
        return mergedFetches(ranges, policy);
    }

    private static List<IndexedRange> nonEmptyRanges(List<RangeRequest> requests) {
        List<IndexedRange> ranges = new ArrayList<>(requests.size());
        for (int i = 0; i < requests.size(); i++) {
            ByteRange range = requests.get(i).range();
            if (range.length() > 0) {
                ranges.add(new IndexedRange(i, range));
            }
        }
        return ranges;
    }

    private static List<PlannedFetch> directFetches(List<IndexedRange> ranges) {
        List<PlannedFetch> fetches = new ArrayList<>(ranges.size());
        for (IndexedRange tagged : ranges) {
            Slice slice = new Slice(tagged.index(), 0, tagged.range().length());
            fetches.add(new PlannedFetch(tagged.range(), List.of(slice)));
        }
        return fetches;
    }

    private static List<PlannedFetch> mergedFetches(List<IndexedRange> ranges, CoalescingPolicy policy) {
        List<IndexedRange> sorted = new ArrayList<>(ranges);
        sorted.sort(BY_OFFSET_THEN_INDEX);

        List<PlannedFetch> fetches = new ArrayList<>();
        List<IndexedRange> members = new ArrayList<>();
        long start = 0;
        long end = 0;
        for (IndexedRange candidate : sorted) {
            if (members.isEmpty()) {
                start = candidate.range().offset();
                end = candidate.range().end();
                members.add(candidate);
                continue;
            }
            long gap = candidate.range().offset() - end;
            long mergedEnd = Math.max(end, candidate.range().end());
            long mergedLength = mergedEnd - start;
            if (gap <= policy.maxGapBytes() && mergedLength <= policy.maxFetchBytes()) {
                end = mergedEnd;
                members.add(candidate);
            } else {
                fetches.add(toFetch(start, end, members));
                members = new ArrayList<>();
                start = candidate.range().offset();
                end = candidate.range().end();
                members.add(candidate);
            }
        }
        fetches.add(toFetch(start, end, members));
        return fetches;
    }

    private static PlannedFetch toFetch(long start, long end, List<IndexedRange> members) {
        List<Slice> slices = new ArrayList<>(members.size());
        for (IndexedRange member : members) {
            int offsetInFetch = (int) (member.range().offset() - start);
            slices.add(new Slice(member.index(), offsetInFetch, member.range().length()));
        }
        return new PlannedFetch(new ByteRange(start, (int) (end - start)), slices);
    }

    /** The bytes of the batch divided by the slots, and at least {@code minPieceBytes}. */
    static long pieceTarget(List<PlannedFetch> fetches, int slots, int minPieceBytes) {
        long batchBytes = 0;
        for (PlannedFetch fetch : fetches) {
            batchBytes += fetch.range().length();
        }
        return Math.max(minPieceBytes, batchBytes / slots);
    }

    /** Cuts the fetches longer than {@code maxFetchBytes}, and returns the same list when there is none. */
    static List<PlannedFetch> split(List<PlannedFetch> fetches, int maxFetchBytes, long pieceTarget) {
        boolean nothingToCut = fetches.stream().noneMatch(fetch -> isAboveCap(fetch, maxFetchBytes));
        if (nothingToCut) {
            return fetches;
        }
        List<PlannedFetch> split = new ArrayList<>();
        for (PlannedFetch fetch : fetches) {
            if (isAboveCap(fetch, maxFetchBytes)) {
                split.addAll(cut(fetch, pieceTarget));
            } else {
                split.add(fetch);
            }
        }
        return split;
    }

    private static boolean isAboveCap(PlannedFetch fetch, int maxFetchBytes) {
        return fetch.range().length() > maxFetchBytes;
    }

    /** Cuts the fetch of one large request into as many pieces of at least {@code pieceTarget} bytes as fit in it. */
    private static List<PlannedFetch> cut(PlannedFetch large, long pieceTarget) {
        requireOneRequest(large);
        long length = large.range().length();
        long count = length / pieceTarget;
        if (count <= 1) {
            return List.of(large);
        }
        List<PlannedFetch> pieces = new ArrayList<>();
        for (long i = 0; i < count; i++) {
            int start = (int) (i * length / count);
            int end = (int) ((i + 1) * length / count);
            pieces.add(piece(large, start, end));
        }
        return pieces;
    }

    /** A piece belongs to one request: cutting a merged fetch would lose its other requests. */
    private static void requireOneRequest(PlannedFetch large) {
        int requests = large.slices().size();
        if (requests != 1) {
            throw new IllegalArgumentException("cannot cut a fetch of " + requests + " requests");
        }
    }

    private static PlannedFetch piece(PlannedFetch large, int start, int end) {
        int requestIndex = large.slices().get(0).requestIndex();
        int length = end - start;
        ByteRange range = new ByteRange(large.range().offset() + start, length);
        Slice slice = new Slice(requestIndex, 0, length, start, true);
        return new PlannedFetch(range, List.of(slice));
    }
}
