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
import java.util.List;
import org.junit.jupiter.api.Test;

class BatchCountsTest {

    /** Two requests of 30 bytes, at 100 and 500 of the object, into targets at positions 7 and 0. */
    private final List<RangeRequest> requests =
            List.of(request(100, ByteBuffer.allocate(40).position(7)), request(500, ByteBuffer.allocate(40)));

    private final BatchCounts counts = BatchCounts.of(requests);

    private static RangeRequest request(long offset, ByteBuffer target) {
        return RangeRequest.of(offset, 30, target);
    }

    /** A piece of 10 bytes of one of the requests. */
    private PlannedFetch piece(int requestIndex, int offsetInRequest) {
        long offset = requests.get(requestIndex).range().offset() + offsetInRequest;
        Slice slice = new Slice(requestIndex, 0, 10, offsetInRequest, true);
        return new PlannedFetch(ByteRange.of(offset, 10), List.of(slice));
    }

    private int position(int requestIndex) {
        return requests.get(requestIndex).target().position();
    }

    @Test
    void piecesCountInAnyOrder() {
        counts.add(piece(0, 20), 10);
        counts.add(piece(0, 10), 10);
        counts.add(piece(0, 0), 10);
        assertThat(position(0)).as("before the end of the batch").isEqualTo(7);

        assertThat(counts.settle()).containsExactly(30, 0);
        assertThat(position(0)).isEqualTo(37);
        assertThat(position(1)).isZero();
    }

    @Test
    void aMissingPieceEndsTheCount() {
        counts.add(piece(0, 0), 10);
        counts.add(piece(0, 20), 10);

        assertThat(counts.settle()).containsExactly(10, 0);
        assertThat(position(0)).isEqualTo(17);
    }

    @Test
    void aMissingFirstPieceCountsNothing() {
        counts.add(piece(0, 10), 10);

        assertThat(counts.settle()).containsExactly(0, 0);
        assertThat(position(0)).isEqualTo(7);
    }

    @Test
    void splitRequestsCountApart() {
        counts.add(piece(1, 10), 4);
        counts.add(piece(0, 0), 3);
        counts.add(piece(1, 20), 10);
        counts.add(piece(0, 10), 10);
        counts.add(piece(1, 0), 10);

        assertThat(counts.settle()).containsExactly(3, 14);
        assertThat(position(0)).isEqualTo(10);
        assertThat(position(1)).isEqualTo(14);
    }

    // a second settlement would move the targets again
    @Test
    void settlesOnlyOnce() {
        counts.add(piece(0, 0), 10);
        counts.settle();

        assertThatThrownBy(counts::settle).isInstanceOf(IllegalStateException.class);

        assertThat(position(0)).isEqualTo(17);
        assertThat(counts.perRequest()).containsExactly(10, 0);
    }

    // whoever reads a whole request writes its count and moves its target
    @Test
    void wholeRequestsAreLeftAlone() {
        PlannedFetch whole = new PlannedFetch(ByteRange.of(500, 30), List.of(new Slice(1, 0, 30)));
        counts.perRequest()[1] = 25;
        requests.get(1).target().position(25);

        counts.add(whole, 25);
        counts.add(piece(0, 0), 10);

        assertThat(counts.settle()).containsExactly(10, 25);
        assertThat(position(1)).isEqualTo(25);
    }
}
