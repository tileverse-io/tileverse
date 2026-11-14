/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.cog.CogLayout.GhostHeader;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class GhostHeaderTest {

    private static final int CLASSIC_HEADER_LENGTH = 8;
    private static final String SIZE_MARKER = "GDAL_STRUCTURAL_METADATA_SIZE=";

    @ParameterizedTest
    @MethodSource("flavors")
    void parsesGhostArea(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ghost("LAYOUT=IFDS_BEFORE_DATA", "BLOCK_ORDER=ROW_MAJOR", "KNOWN_INCOMPATIBLE_EDITION=NO")
                .build();
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(bytes), header);

        assertThat(ghost.present()).isTrue();
        assertThat(ghost.values())
                .containsEntry("LAYOUT", "IFDS_BEFORE_DATA")
                .containsEntry("BLOCK_ORDER", "ROW_MAJOR")
                .containsEntry("KNOWN_INCOMPATIBLE_EDITION", "NO");
        assertThat(ghost.ifdsBeforeData()).isTrue();
        assertThat(ghost.incompatibleEdition()).isFalse();
    }

    @Test
    void absentWhenNoGhostAreaIsPresent() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}))
                .build();
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(bytes), header);

        assertThat(ghost.present()).isFalse();
        assertThat(ghost.values()).isEmpty();
        assertThat(ghost.ifdsBeforeData()).isFalse();
    }

    // GDAL ends the marker line with " bytes": a marker ending otherwise is not its ghost area
    @Test
    void absentWhenTheMarkerEndsOtherwise() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ghost("KNOWN_INCOMPATIBLE_EDITION=YES")
                .build();
        int sizeFieldLength = 6;
        int lastSuffixLetter = CLASSIC_HEADER_LENGTH + SIZE_MARKER.length() + sizeFieldLength + " byte".length();
        bytes[lastSuffixLetter] = 'X';
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(bytes), header);

        assertThat(ghost.present()).isFalse();
        assertThat(ghost.incompatibleEdition()).isFalse();
    }

    @Test
    void reportsKnownIncompatibleEdition() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ghost("KNOWN_INCOMPATIBLE_EDITION=YES")
                .build();
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(bytes), header);

        assertThat(ghost.incompatibleEdition()).isTrue();
    }

    @Test
    void truncatedSizeFieldParsesAsAbsent() {
        byte[] full = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ghost("LAYOUT=IFDS_BEFORE_DATA")
                .build();

        int partialSizeFieldLength = SIZE_MARKER.length() + 3;
        byte[] truncated = Arrays.copyOf(full, CLASSIC_HEADER_LENGTH + partialSizeFieldLength);

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(truncated));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(truncated), header);

        assertThat(ghost.present()).isFalse();
    }

    @Test
    void garbledSizeFieldParsesAsAbsent() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ghost("LAYOUT=IFDS_BEFORE_DATA")
                .build();

        int sizeFieldOffset = CLASSIC_HEADER_LENGTH + SIZE_MARKER.length();
        Arrays.fill(bytes, sizeFieldOffset, sizeFieldOffset + 6, (byte) 'X');

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(bytes), header);

        assertThat(ghost.present()).isFalse();
    }

    @Test
    void negativeSizeFieldParsesAsAbsent() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ghost("LAYOUT=IFDS_BEFORE_DATA")
                .build();

        int sizeFieldOffset = CLASSIC_HEADER_LENGTH + SIZE_MARKER.length();
        byte[] negativeSize = "    -1".getBytes(StandardCharsets.US_ASCII);
        System.arraycopy(negativeSize, 0, bytes, sizeFieldOffset, negativeSize.length);

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));

        GhostHeader ghost = GhostHeader.read(new ByteArrayRangeReader(bytes), header);

        assertThat(ghost.present()).isFalse();
    }

    static Stream<Arguments> flavors() {
        return Stream.of(
                Arguments.of(ByteOrder.LITTLE_ENDIAN, false),
                Arguments.of(ByteOrder.BIG_ENDIAN, false),
                Arguments.of(ByteOrder.LITTLE_ENDIAN, true),
                Arguments.of(ByteOrder.BIG_ENDIAN, true));
    }
}
