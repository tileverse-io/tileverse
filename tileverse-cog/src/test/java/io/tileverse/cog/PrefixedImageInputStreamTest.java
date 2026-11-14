/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

class PrefixedImageInputStreamTest {

    private static final byte[] PREFIX = {10, 11, 12, 13};

    @Test
    void positionsBelowThePrefixLengthComeFromThePrefix() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(40))) {
            byte[] read = new byte[4];
            stream.readFully(read);

            assertThat(read).containsExactly(10, 11, 12, 13);
            assertThat(stream.getStreamPosition()).isEqualTo(4);
        }
    }

    @Test
    void positionsAtOrAboveThePrefixLengthComeFromTheSourceShiftedBackByIt() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(40))) {
            stream.seek(PREFIX.length + 7);
            byte[] read = new byte[3];
            stream.readFully(read);

            assertThat(read).containsExactly(7, 8, 9);
        }
    }

    @Test
    void aReadSpanningTheBoundaryIsServedFromBothSides() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(40))) {
            stream.seek(2);
            byte[] read = new byte[5];
            stream.readFully(read);

            assertThat(read).containsExactly(12, 13, 0, 1, 2);
            assertThat(stream.getStreamPosition()).isEqualTo(7);
        }
    }

    @Test
    void singleByteReadsCrossTheBoundaryOneByteAtATime() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(40))) {
            stream.seek(3);

            assertThat(stream.read()).isEqualTo(13);
            assertThat(stream.read()).isZero();
            assertThat(stream.read()).isEqualTo(1);
            assertThat(stream.getStreamPosition()).isEqualTo(6);
        }
    }

    @Test
    void readReturnsMinusOneAtTheEndOfTheSource() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(8))) {
            stream.seek(PREFIX.length + 8);

            assertThat(stream.read(new byte[4], 0, 4)).isEqualTo(-1);
            assertThat(stream.read()).isEqualTo(-1);
        }
    }

    @Test
    void readReturnsAPartialCountWhenTheSourceEndsMidRead() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(8))) {
            stream.seek(PREFIX.length + 6);

            assertThat(stream.read(new byte[5], 0, 5)).isEqualTo(2);
            assertThat(stream.getStreamPosition()).isEqualTo(PREFIX.length + 8);
        }
    }

    @Test
    void lengthIsThePrefixPlusTheSource() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, source(40))) {
            assertThat(stream.length()).isEqualTo(44);
        }
    }

    @Test
    void lengthIsUnknownWhenTheSourceSizeIs() throws Exception {
        try (PrefixedImageInputStream stream = open(PREFIX, new SizelessRangeReader(source(40)))) {
            assertThat(stream.length()).isEqualTo(-1);
        }
    }

    @Test
    void closingLeavesTheReaderStackOpen() throws Exception {
        CloseRecordingRangeReader stack = new CloseRecordingRangeReader(source(40));
        PrefixedImageInputStream stream = open(PREFIX, stack);

        stream.close();

        assertThat(stack.closed()).isFalse();
        assertThatThrownBy(stream::read).isInstanceOf(IOException.class);
    }

    @Test
    void tileRangesAreFetchedOnceInOneBatchAndThenServedFromMemory() throws Exception {
        CountingRangeReader counting = new CountingRangeReader(source(40));
        List<ByteRange> tiles = List.of(new ByteRange(8, 4), new ByteRange(20, 4));

        try (PrefixedImageInputStream stream = new PrefixedImageInputStream(PREFIX, counting, tiles)) {
            byte[] read = new byte[4];
            stream.seek(PREFIX.length + 20);
            stream.readFully(read);
            assertThat(read).containsExactly(20, 21, 22, 23);

            stream.seek(PREFIX.length + 8);
            stream.readFully(read);
            assertThat(read).containsExactly(8, 9, 10, 11);

            stream.seek(PREFIX.length + 9);
            assertThat(stream.read()).isEqualTo(9);
        }

        assertThat(counting.calls()).isEqualTo(1);
        assertThat(counting.recorded()).hasSize(2);
    }

    @Test
    void readsOutsideTheDeclaredTilesGoStraightToTheStack() throws Exception {
        CountingRangeReader counting = new CountingRangeReader(source(40));
        List<ByteRange> tiles = List.of(new ByteRange(8, 4));

        try (PrefixedImageInputStream stream = new PrefixedImageInputStream(PREFIX, counting, tiles)) {
            stream.seek(PREFIX.length + 30);
            byte[] read = new byte[2];
            stream.readFully(read);

            assertThat(read).containsExactly(30, 31);
        }

        assertThat(counting.recorded()).singleElement().satisfies(range -> {
            assertThat(range[0]).isEqualTo(30);
            assertThat(range[1]).isEqualTo(2);
        });
    }

    @Test
    void aTruncatedTileIsReportedRatherThanDecodedFromPadding() throws Exception {
        List<ByteRange> tiles = List.of(new ByteRange(6, 8));

        try (PrefixedImageInputStream stream = new PrefixedImageInputStream(PREFIX, source(10), tiles)) {
            stream.seek(PREFIX.length + 6);

            assertThatThrownBy(() -> stream.readFully(new byte[8]))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("only 4 are readable");
        }
    }

    private static PrefixedImageInputStream open(byte[] prefix, RangeReader stack) {
        return new PrefixedImageInputStream(prefix, stack);
    }

    /** A source whose byte at every offset is that offset, making a misplaced read obvious. */
    private static ByteArrayRangeReader source(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = (byte) i;
        }
        return new ByteArrayRangeReader(data);
    }

    private static final class SizelessRangeReader implements RangeReader {

        private final RangeReader delegate;

        private SizelessRangeReader(RangeReader delegate) {
            this.delegate = delegate;
        }

        @Override
        public int readRange(long offset, int length, ByteBuffer target) {
            return delegate.readRange(offset, length, target);
        }

        @Override
        public BatchReadResult readRanges(List<RangeRequest> requests) {
            return delegate.readRanges(requests);
        }

        @Override
        public OptionalLong size() {
            return OptionalLong.empty();
        }

        @Override
        public String getSourceIdentifier() {
            return delegate.getSourceIdentifier();
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }

    private static final class CloseRecordingRangeReader implements RangeReader {

        private final RangeReader delegate;
        private boolean closed;

        private CloseRecordingRangeReader(RangeReader delegate) {
            this.delegate = delegate;
        }

        boolean closed() {
            return closed;
        }

        @Override
        public int readRange(long offset, int length, ByteBuffer target) {
            return delegate.readRange(offset, length, target);
        }

        @Override
        public OptionalLong size() {
            return delegate.size();
        }

        @Override
        public String getSourceIdentifier() {
            return delegate.getSourceIdentifier();
        }

        @Override
        public void close() throws IOException {
            closed = true;
            delegate.close();
        }
    }
}
