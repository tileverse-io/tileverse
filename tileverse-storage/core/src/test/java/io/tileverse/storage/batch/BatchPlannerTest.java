/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.batch.PlannedFetch.Slice;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IntSummaryStatistics;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class BatchPlannerTest {

    private static final int KIB = 1024;
    private static final int MIB = 1024 * KIB;
    private static final int MAX_FETCH = 32 * MIB;

    private static RangeRequest request(long offset, int length) {
        return RangeRequest.of(offset, length, ByteBuffer.allocate(Math.max(1, length)));
    }

    /** Plans a batch with one slot: no request is cut into pieces. */
    private static List<PlannedFetch> planWhole(List<RangeRequest> requests, CoalescingPolicy policy) {
        return BatchPlanner.plan(requests, policy, 1, 1).fetches();
    }

    @Test
    void noneYieldsOneDirectFetchPerRequestInRequestOrder() {
        List<RangeRequest> requests = List.of(request(100, 10), request(0, 10), request(100, 10));

        List<PlannedFetch> fetches = planWhole(requests, CoalescingPolicy.NONE);

        assertThat(fetches).hasSize(3);
        assertThat(fetches.get(0).range()).isEqualTo(ByteRange.of(100, 10));
        assertThat(fetches.get(1).range()).isEqualTo(ByteRange.of(0, 10));
        assertThat(fetches.get(2).range()).isEqualTo(ByteRange.of(100, 10));
        assertThat(fetches).allMatch(PlannedFetch::isDirect);
        assertThat(fetches.get(2).slices().get(0).requestIndex()).isEqualTo(2);
    }

    @Test
    void zeroLengthRequestsNeverReachAFetch() {
        List<RangeRequest> requests = List.of(request(0, 0), request(50, 0));
        assertThat(planWhole(requests, CoalescingPolicy.NONE)).isEmpty();
        assertThat(planWhole(requests, new CoalescingPolicy(1024, 4096))).isEmpty();
    }

    @Test
    void mergesRequestsWithinTheGapBudget() {
        List<RangeRequest> requests = List.of(request(0, 10), request(20, 10));

        List<PlannedFetch> fetches = planWhole(requests, new CoalescingPolicy(16, 1000));

        assertThat(fetches).hasSize(1);
        PlannedFetch fetch = fetches.get(0);
        assertThat(fetch.range()).isEqualTo(ByteRange.of(0, 30));
        assertThat(fetch.slices()).containsExactly(new Slice(0, 0, 10), new Slice(1, 20, 10));
    }

    @Test
    void gapEqualToTheBudgetMergesOneByteMoreDoesNot() {
        CoalescingPolicy policy = new CoalescingPolicy(16, 1000);
        assertThat(planWhole(List.of(request(0, 10), request(26, 10)), policy)).hasSize(1);
        assertThat(planWhole(List.of(request(0, 10), request(27, 10)), policy)).hasSize(2);
    }

    @Test
    void maxFetchBytesStartsANewFetch() {
        CoalescingPolicy policy = new CoalescingPolicy(1000, 25);
        assertThat(planWhole(List.of(request(0, 10), request(15, 10)), policy)).hasSize(1);
        assertThat(planWhole(List.of(request(0, 10), request(16, 10)), policy)).hasSize(2);
    }

    @Test
    void overlappingAndDuplicateRangesAlwaysQualifyForTheCurrentFetch() {
        CoalescingPolicy zeroGap = new CoalescingPolicy(0, 1000);

        List<PlannedFetch> overlapping = planWhole(List.of(request(0, 100), request(50, 100)), zeroGap);
        assertThat(overlapping).hasSize(1);
        assertThat(overlapping.get(0).range()).isEqualTo(ByteRange.of(0, 150));

        List<PlannedFetch> duplicates = planWhole(List.of(request(10, 20), request(10, 20)), zeroGap);
        assertThat(duplicates).hasSize(1);
        assertThat(duplicates.get(0).slices()).containsExactly(new Slice(0, 0, 20), new Slice(1, 0, 20));
    }

    @Test
    void containedRangeBecomesASliceWithoutGrowingTheFetch() {
        List<PlannedFetch> fetches =
                planWhole(List.of(request(0, 100), request(10, 20)), new CoalescingPolicy(0, 1000));

        assertThat(fetches).hasSize(1);
        assertThat(fetches.get(0).range()).isEqualTo(ByteRange.of(0, 100));
        assertThat(fetches.get(0).slices()).containsExactly(new Slice(0, 0, 100), new Slice(1, 10, 20));
    }

    @Test
    void aFetchAlwaysAcceptsItsFirstRequestEvenPastTheCap() {
        List<PlannedFetch> fetches = planWhole(List.of(request(0, 100)), new CoalescingPolicy(0, 10));

        assertThat(fetches).hasSize(1);
        assertThat(fetches.get(0).range()).isEqualTo(ByteRange.of(0, 100));
    }

    @Test
    void equalOffsetsKeepRequestOrder() {
        List<PlannedFetch> fetches = planWhole(List.of(request(5, 10), request(5, 4)), new CoalescingPolicy(0, 1000));

        assertThat(fetches).hasSize(1);
        assertThat(fetches.get(0).slices()).containsExactly(new Slice(0, 0, 10), new Slice(1, 0, 4));
    }

    @Test
    void unorderedRequestsComeBackAsAscendingFetchesWithOriginalIndices() {
        List<RangeRequest> requests = List.of(request(1000, 10), request(0, 10));

        List<PlannedFetch> fetches = planWhole(requests, new CoalescingPolicy(0, 10_000));

        assertThat(fetches).hasSize(2);
        assertThat(fetches.get(0).range()).isEqualTo(ByteRange.of(0, 10));
        assertThat(fetches.get(0).slices().get(0).requestIndex()).isEqualTo(1);
        assertThat(fetches.get(1).range()).isEqualTo(ByteRange.of(1000, 10));
        assertThat(fetches.get(1).slices().get(0).requestIndex()).isZero();
    }

    @Test
    void plannerNeverTouchesTargets() {
        RangeRequest request = request(0, 10);
        planWhole(List.of(request), new CoalescingPolicy(0, 1000));
        assertThat(request.target().position()).isZero();
    }

    // request lengths, slots, shortest piece, and the expected number of pieces of each request
    static Stream<Arguments> batches() {
        List<Integer> largeAndSmall = new ArrayList<>(List.of(150 * MIB));
        largeAndSmall.addAll(Collections.nCopies(10, 64 * KIB));
        List<Integer> sevenAndWhole = new ArrayList<>(List.of(7));
        sevenAndWhole.addAll(Collections.nCopies(10, 1));
        List<Integer> sevenLarge = Collections.nCopies(7, 60 * MIB);
        List<Integer> sevenWhole = Collections.nCopies(7, 1);
        List<Integer> moreThanAnInt = Collections.nCopies(3, 1024 * MIB);
        return Stream.of(
                Arguments.of(List.of(40 * MIB), 8, 16 * MIB, List.of(2)),
                Arguments.of(List.of(48 * MIB - 1), 8, 16 * MIB, List.of(2)),
                Arguments.of(List.of(48 * MIB), 8, 16 * MIB, List.of(3)),
                Arguments.of(List.of(256 * MIB), 8, 16 * MIB, List.of(8)),
                Arguments.of(List.of(1024 * MIB), 8, 8 * MIB, List.of(8)),
                Arguments.of(largeAndSmall, 8, 16 * MIB, sevenAndWhole),
                Arguments.of(sevenLarge, 8, 8 * MIB, sevenWhole),
                Arguments.of(List.of(200 * MIB, 100 * MIB), 8, 8 * MIB, List.of(5, 2)),
                Arguments.of(moreThanAnInt, 8, 8 * MIB, List.of(2, 2, 2)),
                Arguments.of(List.of(256 * MIB), 1, 8 * MIB, List.of(1)),
                Arguments.of(List.of(100 * MIB), Integer.MAX_VALUE, 8 * MIB, List.of(12)),
                Arguments.of(List.of(MAX_FETCH), 8, 8 * MIB, List.of(1)),
                Arguments.of(List.of(MAX_FETCH + 1), 8, 8 * MIB, List.of(4)));
    }

    @ParameterizedTest
    @MethodSource("batches")
    void splitsByWeight(List<Integer> lengths, int slots, int minPieceBytes, List<Integer> expectedPieces) {
        List<PlannedFetch> split = split(wholeFetches(lengths), slots, minPieceBytes);

        List<Integer> pieces = new ArrayList<>();
        for (int index = 0; index < lengths.size(); index++) {
            pieces.add(fetchesOf(index, split).size());
        }
        assertThat(pieces).isEqualTo(expectedPieces);
    }

    @ParameterizedTest
    @MethodSource("batches")
    void piecesCoverTheFetch(List<Integer> lengths, int slots, int minPieceBytes) {
        List<PlannedFetch> whole = wholeFetches(lengths);

        List<PlannedFetch> split = split(whole, slots, minPieceBytes);

        assertThat(split).extracting(fetch -> fetch.range().offset()).isSorted();
        for (int index = 0; index < whole.size(); index++) {
            assertCoverInEqualParts(whole.get(index).range(), index, fetchesOf(index, split));
        }
    }

    @Test
    void overlappingLargeFetchesSplitApart() {
        List<RangeRequest> requests = List.of(request(0, 30), request(10, 30));

        BatchPlan plan = BatchPlanner.plan(requests, new CoalescingPolicy(0, 10), 4, 5);

        assertThat(plan.pieceTarget()).isEqualTo(15);
        assertThat(plan.fetches())
                .containsExactly(piece(0, 15, 0, 0), piece(15, 15, 0, 15), piece(10, 15, 1, 0), piece(25, 15, 1, 15));
    }

    @Test
    void rejectsCuttingAMergedFetch() {
        PlannedFetch merged = new PlannedFetch(ByteRange.of(0, 20), List.of(new Slice(0, 0, 10), new Slice(1, 10, 10)));
        List<PlannedFetch> fetches = List.of(merged);

        assertThatThrownBy(() -> BatchPlanner.split(fetches, 15, 5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("cannot cut a fetch of 2 requests");
    }

    @Test
    void smallBatchKeepsItsFetches() {
        List<PlannedFetch> small = wholeFetches(List.of(MAX_FETCH, 64 * KIB));

        assertThat(BatchPlanner.split(small, MAX_FETCH, MIB)).isSameAs(small);
    }

    @Test
    void mergingDisabledStillSplits() {
        List<RangeRequest> requests = List.of(request(100, 4), request(50, 21), request(104, 4));

        BatchPlan plan = BatchPlanner.plan(requests, new CoalescingPolicy(-1, 10), 8, 10);

        assertThat(plan.pieceTarget()).isEqualTo(10);
        assertThat(plan.fetches())
                .containsExactly(whole(100, 4, 0), piece(50, 10, 1, 0), piece(60, 11, 1, 10), whole(104, 4, 2));
    }

    @Test
    void noneKeepsLargeRequestsWhole() {
        BatchPlan plan = BatchPlanner.plan(List.of(request(0, 100)), CoalescingPolicy.NONE, 8, 10);

        assertThat(plan.fetches()).containsExactly(whole(0, 100, 0));
    }

    @Test
    void emptyBatchHasNoFetch() {
        BatchPlan plan = BatchPlanner.plan(List.of(request(0, 0)), new CoalescingPolicy(0, 10), 8, 5);

        assertThat(plan.fetches()).isEmpty();
        assertThat(plan.pieceTarget()).isEqualTo(5);
    }

    @Test
    void rejectsNoSlotAndNoPieceLength() {
        List<RangeRequest> requests = List.of(request(0, 10));
        CoalescingPolicy policy = new CoalescingPolicy(0, 10);

        assertThatThrownBy(() -> BatchPlanner.plan(requests, policy, 0, 5))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("slots must be positive: 0");
        assertThatThrownBy(() -> BatchPlanner.plan(requests, policy, 8, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("minPieceBytes must be positive: 0");
    }

    private static List<PlannedFetch> split(List<PlannedFetch> fetches, int slots, int minPieceBytes) {
        long pieceTarget = BatchPlanner.pieceTarget(fetches, slots, minPieceBytes);
        return BatchPlanner.split(fetches, MAX_FETCH, pieceTarget);
    }

    /** One fetch per length, one after the other. Requests of these lengths would need their buffers. */
    private static List<PlannedFetch> wholeFetches(List<Integer> lengths) {
        List<PlannedFetch> fetches = new ArrayList<>();
        long offset = 1_000;
        for (int index = 0; index < lengths.size(); index++) {
            int length = lengths.get(index);
            fetches.add(whole(offset, length, index));
            offset += length;
        }
        return fetches;
    }

    private static List<PlannedFetch> fetchesOf(int requestIndex, List<PlannedFetch> fetches) {
        return fetches.stream()
                .filter(fetch -> fetch.slices().get(0).requestIndex() == requestIndex)
                .toList();
    }

    private static void assertCoverInEqualParts(ByteRange request, int requestIndex, List<PlannedFetch> parts) {
        IntSummaryStatistics lengths = new IntSummaryStatistics();
        boolean pieces = parts.size() > 1;
        long nextOffset = request.offset();
        for (PlannedFetch part : parts) {
            int length = part.range().length();
            int offsetInRequest = (int) (nextOffset - request.offset());
            assertThat(part.range().offset()).isEqualTo(nextOffset);
            assertThat(part.slices()).containsExactly(new Slice(requestIndex, 0, length, offsetInRequest, pieces));
            lengths.accept(length);
            nextOffset += length;
        }
        assertThat(nextOffset).isEqualTo(request.end());
        assertThat(lengths.getMax() - lengths.getMin()).isLessThanOrEqualTo(1);
    }

    private static PlannedFetch whole(long offset, int length, int requestIndex) {
        return new PlannedFetch(ByteRange.of(offset, length), List.of(new Slice(requestIndex, 0, length)));
    }

    private static PlannedFetch piece(long offset, int length, int requestIndex, int offsetInRequest) {
        Slice slice = new Slice(requestIndex, 0, length, offsetInRequest, true);
        return new PlannedFetch(ByteRange.of(offset, length), List.of(slice));
    }
}
