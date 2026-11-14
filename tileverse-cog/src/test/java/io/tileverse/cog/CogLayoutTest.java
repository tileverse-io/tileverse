/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.cog.CogVerificationException.Reason;
import io.tileverse.storage.RangeReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

class CogLayoutTest {

    /**
     * The round trips allowed to open {@link #pyramidWithLargeIndex}, whatever its IFD count. With the IFD tables
     * first, one read fetches the block holding them, and one batched read the first tile offsets stored past the large
     * index. With the values after each IFD, the large index pushes the overview tables into a later block: one read
     * for each of the two blocks.
     */
    private static final int MAX_OPEN_READS = 2;

    private static final int TAG_COLOR_MAP = 320;

    /** The first of a run of private tags, for values of no meaning to the reader. */
    private static final int FIRST_PRIVATE_TAG = 65_000;

    /** The tiles of the full-resolution level of {@link #pyramidWithLargeIndex}: 80 KB of tile offsets. */
    private static final int LARGE_INDEX_TILES = 10_000;

    @ParameterizedTest
    @MethodSource("flavors")
    void headerEndIsMinimumAcrossIfdsWithGhost(ByteOrder order, boolean bigTiff) {
        long fullResTileOffset = 9000;
        long overviewTileOffset = 5000;

        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ghost("LAYOUT=IFDS_BEFORE_DATA")
                .ifd(tiledIfd(fullResTileOffset))
                .ifd(tiledIfd(overviewTileOffset))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.headerEnd()).isEqualTo(overviewTileOffset);
        assertThat(layout.ifds()).hasSize(2);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void headerEndIsMinimumAcrossIfdsWithoutGhost(ByteOrder order, boolean bigTiff) {
        long fullResTileOffset = 9000;
        long overviewTileOffset = 5000;

        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(fullResTileOffset))
                .ifd(tiledIfd(overviewTileOffset))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.headerEnd()).isEqualTo(overviewTileOffset);
        assertThat(layout.ghost().present()).isFalse();
    }

    // GDAL's sparse files give a tile without data the offset 0, inside the file header
    @ParameterizedTest
    @MethodSource("flavors")
    void emptyFirstTileDoesNotEndHeader(ByteOrder order, boolean bigTiff) {
        long overviewTileOffset = 5000;

        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(emptyTiledIfd())
                .ifd(tiledIfd(overviewTileOffset))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.headerEnd()).isEqualTo(overviewTileOffset);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void allFirstTilesEmptyEndAtMetadata(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(emptyTiledIfd())
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.headerEnd()).isEqualTo(ifdTableEnd(bytes));
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void strippedTiffIsRejected(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(
                        TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.STRIP_OFFSETS, TiffTag.TYPE_LONG, new long[] {500}),
                        TiffTestData.entry(TiffTag.ROWS_PER_STRIP, TiffTag.TYPE_LONG, new long[] {16}))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.STRIPPED);
        assertThat(exception.getMessage()).containsIgnoringCase("re-tile");
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void secondIfdPlacedAfterTileDataIsRejected(ByteOrder order, boolean bigTiff) {
        long placeholderOffset = 999_999;
        byte[] probe = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(placeholderOffset))
                .ifd(tiledIfd(placeholderOffset))
                .build();
        long secondIfdTableOffset = ifdTableEnd(probe);

        // IFD0's tile data starts where IFD1's table sits, as in a file with an overview IFD appended by gdaladdo
        // after the tile data.
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(secondIfdTableOffset))
                .ifd(tiledIfd(placeholderOffset))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.METADATA_AFTER_TILE_DATA);
        assertThat(exception.getMessage()).contains(Long.toString(secondIfdTableOffset));
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineArrayPlacedAfterTileDataIsRejected(ByteOrder order, boolean bigTiff) {
        long placeholderOffset = 999_999;
        long[] bitsPerSample = {8, 8, 8, 8, 8}; // 10 bytes: out-of-line in every header flavor

        byte[] probe = ifdWithBitsPerSample(order, bigTiff, placeholderOffset, bitsPerSample);
        long bitsPerSampleOffset = ifdTableEnd(probe);

        byte[] bytes = ifdWithBitsPerSample(order, bigTiff, bitsPerSampleOffset, bitsPerSample);

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.METADATA_AFTER_TILE_DATA);
        assertThat(exception.getMessage()).contains(Long.toString(bitsPerSampleOffset));
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void incompatibleEditionIsRejected(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ghost("KNOWN_INCOMPATIBLE_EDITION=YES")
                .ifd(tiledIfd(5000))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.INCOMPATIBLE_EDITION);
        assertThat(exception).hasMessageContaining("edited after it was written");
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void tooLongIfdChainIsRejected(ByteOrder order, boolean bigTiff) {
        TiffTestData builder = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);
        for (int i = 0; i < 65; i++) {
            builder = builder.ifd(tiledIfd(100_000 + i));
        }
        byte[] bytes = builder.build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.IFD_CHAIN_TOO_LONG);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void loopingIfdChainIsRejected(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(100_000))
                .build();

        byte[] looping = withSelfLoopingChain(bytes, order, bigTiff);

        ByteArrayRangeReader reader = new ByteArrayRangeReader(looping);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.IFD_CHAIN_TOO_LONG);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void maskIfdIsExcludedFromIfdsButKeptInAllIfds(ByteOrder order, boolean bigTiff) {
        List<TiffTestData.Entry> fullRes = tiledIfdEntries(500_000);
        List<TiffTestData.Entry> mask = tiledIfdEntries(600_000);
        mask.add(TiffTestData.entry(TiffTag.NEW_SUBFILE_TYPE, TiffTag.TYPE_LONG, new long[] {4}));
        List<TiffTestData.Entry> overview = tiledIfdEntries(700_000);

        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(fullRes.toArray(TiffTestData.Entry[]::new))
                .ifd(mask.toArray(TiffTestData.Entry[]::new))
                .ifd(overview.toArray(TiffTestData.Entry[]::new))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.allIfds()).hasSize(3);
        assertThat(layout.allIfds().get(1).isMask()).isTrue();
        assertThat(layout.ifds()).hasSize(2);
        assertThat(layout.ifds()).extracting(CogIfd::isMask).containsOnly(false);
        assertThat(layout.physicalIndex(0)).isZero();
        assertThat(layout.physicalIndex(1)).isEqualTo(2);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void maskOfPairsEachImageLevelWithTheMaskOfItsOwnSize(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(512, 512, 500_000))
                .ifd(maskIfd(512, 512, 600_000))
                .ifd(tiledIfd(256, 256, 700_000))
                .ifd(maskIfd(256, 256, 800_000))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.maskOf(layout.ifds().get(0))).map(CogIfd::index).contains(1);
        assertThat(layout.maskOf(layout.ifds().get(1))).map(CogIfd::index).contains(3);
    }

    @Test
    void maskOfIsEmptyForALevelWithNoMaskOfItsSize() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(tiledIfd(512, 512, 500_000))
                .ifd(maskIfd(512, 512, 600_000))
                .ifd(tiledIfd(256, 256, 700_000))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.maskOf(layout.ifds().get(1))).isEmpty();
    }

    @Test
    void maskOfIsEmptyWhenTheFileHasNoMask() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(tiledIfd(512, 512, 500_000))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.maskOf(layout.ifds().get(0))).isEmpty();
    }

    /**
     * A chain placing the smaller image first, as an unusual writer or a multi-page document may, must not scramble the
     * resolution ladder: {@link CogLayout#ifds()} orders images by descending pixel area, while
     * {@link CogLayout#allIfds()} keeps the physical order.
     */
    @ParameterizedTest
    @MethodSource("flavors")
    void ifdsAreOrderedByDescendingPixelAreaRegardlessOfPhysicalOrder(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(256, 256, 10_000))
                .ifd(tiledIfd(512, 512, 20_000))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.allIfds()).extracting(CogIfd::width).containsExactly(256L, 512L);
        assertThat(layout.ifds()).extracting(CogIfd::width).containsExactly(512L, 256L);
        assertThat(layout.physicalIndex(0)).isEqualTo(1);
        assertThat(layout.physicalIndex(1)).isZero();
    }

    @Test
    void fileWithNoIfdsIsRejected() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN).build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.NOT_TIFF);
    }

    @Test
    void fileWithOnlyMaskIfdsIsRejected() {
        List<TiffTestData.Entry> mask1 = tiledIfdEntries(5000);
        mask1.add(TiffTestData.entry(TiffTag.NEW_SUBFILE_TYPE, TiffTag.TYPE_LONG, new long[] {4}));
        List<TiffTestData.Entry> mask2 = tiledIfdEntries(6000);
        mask2.add(TiffTestData.entry(TiffTag.NEW_SUBFILE_TYPE, TiffTag.TYPE_LONG, new long[] {4}));

        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(mask1.toArray(TiffTestData.Entry[]::new))
                .ifd(mask2.toArray(TiffTestData.Entry[]::new))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.NO_TILE_OFFSETS);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void singleTileIfdHasInlineTileOffsets(ByteOrder order, boolean bigTiff) {
        long tileOffset = 5000;
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(tiledIfd(tileOffset))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        CogIfd.ArrayRef tileOffsets = layout.ifds().get(0).tileOffsets();
        assertThat(tileOffsets.position()).isEqualTo(-1);
        assertThat(tileOffsets.inline()).containsExactly(tileOffset);
        assertThat(layout.headerEnd()).isEqualTo(tileOffset);
    }

    @ParameterizedTest
    @MethodSource("pyramids")
    void openPerformsABoundedNumberOfReads(ByteOrder order, boolean bigTiff, int levels, boolean valuesAfterEachIfd) {
        byte[] bytes = pyramidWithLargeIndex(order, bigTiff, levels, valuesAfterEachIfd);
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(bytes));

        CogLayout layout = CogLayout.open(new HeaderBlocks(counting));

        assertThat(counting.calls()).isLessThanOrEqualTo(MAX_OPEN_READS);
        assertThat(layout.allIfds()).hasSize(levels);
        assertThat(layout.headerEnd()).isEqualTo(firstTileOffset(levels - 1));
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void ifdsPastTheFirstBlockAreRead(ByteOrder order, boolean bigTiff) {
        // The ghost area ends a few bytes before 64 KB: the first IFD table crosses the end of the first block, and the
        // second lies past it.
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ghost("LAYOUT=IFDS_BEFORE_DATA", "PADDING=" + "x".repeat(65_440))
                .ifd(tiledIfd(200_000))
                .ifd(tiledIfd(100_000))
                .build();

        CogLayout layout = CogLayout.open(new HeaderBlocks(new ByteArrayRangeReader(bytes)));

        assertThat(layout.allIfds()).hasSize(2);
        assertThat(layout.headerEnd()).isEqualTo(100_000);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineShortTileOffsetsAreDecoded(ByteOrder order, boolean bigTiff) {
        // 10 bytes: out-of-line in every header flavor.
        long[] tileOffsets = {40_000, 100, 200, 300, 400};
        long[] tileByteCounts = {1024, 1024, 1024, 1024, 1024};

        assertOutOfLineFirstTileOffsetDecodes(order, bigTiff, TiffTag.TYPE_SHORT, tileOffsets, tileByteCounts, 40_000);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineLongTileOffsetsAreDecoded(ByteOrder order, boolean bigTiff) {
        // 16 bytes: out-of-line in every header flavor.
        long[] tileOffsets = {50_000, 50_004, 50_008, 50_012};
        long[] tileByteCounts = {1024, 1024, 1024, 1024};

        assertOutOfLineFirstTileOffsetDecodes(order, bigTiff, TiffTag.TYPE_LONG, tileOffsets, tileByteCounts, 50_000);
    }

    private static void assertOutOfLineFirstTileOffsetDecodes(
            ByteOrder order,
            boolean bigTiff,
            int type,
            long[] tileOffsets,
            long[] tileByteCounts,
            long expectedHeaderEnd) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(
                        TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {512}),
                        TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_OFFSETS, type, tileOffsets),
                        TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, type, tileByteCounts))
                .build();

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        CogIfd.ArrayRef tileOffsetsRef = layout.ifds().get(0).tileOffsets();
        assertThat(tileOffsetsRef.position()).isGreaterThanOrEqualTo(0);
        assertThat(tileOffsetsRef.inline()).isNull();
        assertThat(layout.headerEnd()).isEqualTo(expectedHeaderEnd);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineTagValuesAreLoadedAtOpen(ByteOrder order, boolean bigTiff) {
        long[] geoKeys = {1, 1, 0, 1, 3072, 0, 1, 32633};
        List<TiffTestData.Entry> entries = tiledIfdEntries(50_000);
        entries.add(TiffTestData.entry(TiffTag.GEO_KEY_DIRECTORY, TiffTag.TYPE_SHORT, geoKeys));
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogLayout layout = CogLayout.open(new ByteArrayRangeReader(bytes));

        IfdEntry keys =
                layout.ifds().get(0).table().entry(TiffTag.GEO_KEY_DIRECTORY).orElseThrow();
        assertThat(keys.isInline(bigTiff)).isFalse();
        assertThat(keys.hasValue()).isTrue();
        assertThat(keys.asLong(7, order)).isEqualTo(32633);
    }

    // the tile index is read by window, never whole
    @ParameterizedTest
    @MethodSource("flavors")
    void tileIndexArraysAreNotLoadedAtOpen(ByteOrder order, boolean bigTiff) {
        long[] tileOffsets = {50_000, 51_000, 52_000, 53_000};
        long[] tileByteCounts = {1000, 1000, 1000, 1000};
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(
                        TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {1024}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, tileOffsets),
                        TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, TiffTag.TYPE_LONG, tileByteCounts))
                .build();

        CogLayout layout = CogLayout.open(new ByteArrayRangeReader(bytes));

        IfdTable table = layout.ifds().get(0).table();
        assertThat(table.entry(TiffTag.TILE_OFFSETS).orElseThrow().hasValue()).isFalse();
        assertThat(table.entry(TiffTag.TILE_BYTE_COUNTS).orElseThrow().hasValue())
                .isFalse();
    }

    @Test
    void aValueTooLargeToKeepStaysUnloaded() {
        long[] hugeColorMap = new long[CogLayout.MAX_LOADED_VALUE_BYTES / 2 + 1];
        List<TiffTestData.Entry> entries = tiledIfdEntries(3_000_000);
        entries.add(TiffTestData.entry(TAG_COLOR_MAP, TiffTag.TYPE_SHORT, hugeColorMap));
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogLayout layout = CogLayout.open(new ByteArrayRangeReader(bytes));

        IfdEntry colorMap = layout.ifds().get(0).table().entry(TAG_COLOR_MAP).orElseThrow();
        assertThat(colorMap.hasValue()).isFalse();
    }

    @Test
    void aTagValueCutByTheEndOfTheFileIsRejected() {
        long[] geoKeys = {1, 1, 0, 1, 3072, 0, 1, 32633};
        List<TiffTestData.Entry> entries = tiledIfdEntries(0, 0);
        entries.add(TiffTestData.entry(TiffTag.GEO_KEY_DIRECTORY, TiffTag.TYPE_SHORT, geoKeys));
        byte[] whole = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();
        long valueOffset = ifdTableEnd(whole);
        byte[] cut = Arrays.copyOf(whole, Math.toIntExact(valueOffset + 4));

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(cut));

        assertThat(exception.getMessage()).contains("tag " + TiffTag.GEO_KEY_DIRECTORY);
    }

    @Test
    void aTileIndexCutByTheEndOfTheFileIsRejected() {
        byte[] whole = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(levelEntries(0, 2))
                .build();
        long tileOffsetsPosition = ifdTableEnd(whole);
        byte[] cut = Arrays.copyOf(whole, Math.toIntExact(tileOffsetsPosition + 2));

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(cut));

        assertThat(exception.getMessage()).contains("tile index array at offset " + tileOffsetsPosition);
    }

    // a level of two tiles with one tile offset: a window over the second tile would find no entry
    @Test
    void aTileArrayShorterThanTheGridIsRejected() {
        List<TiffTestData.Entry> entries = tiledIfdEntries(5000);
        entries.set(0, TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}));
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(bytes));

        assertThat(exception.getMessage()).contains("2 tiles").contains("tag " + TiffTag.TILE_OFFSETS);
    }

    @ParameterizedTest
    @ValueSource(ints = {TiffTag.IMAGE_WIDTH, TiffTag.IMAGE_LENGTH, TiffTag.TILE_WIDTH, TiffTag.TILE_LENGTH})
    void aZeroSizeIsRejected(int tag) {
        List<TiffTestData.Entry> entries = tiledIfdEntries(5000);
        TiffTestData.Entry zero = TiffTestData.entry(tag, TiffTag.TYPE_LONG, new long[] {0});
        entries.replaceAll(entry -> entry.tag() == tag ? zero : entry);
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(bytes));

        assertThat(exception.getMessage()).contains("tag " + tag);
    }

    // a file cannot make the reader allocate without bound, and its large values do not displace its small ones
    @Test
    void valuesPastTheFileTotalStayUnloaded() {
        long[] largestKept = new long[CogLayout.MAX_LOADED_VALUE_BYTES / 2];
        long[] geoKeys = {1, 1, 0, 1, 3072, 0, 1, 32633};
        int fitting = CogLayout.MAX_LOADED_FILE_BYTES / CogLayout.MAX_LOADED_VALUE_BYTES;
        List<TiffTestData.Entry> entries = tiledIfdEntries(0, 0);
        for (int value = 0; value <= fitting; value++) {
            entries.add(TiffTestData.entry(FIRST_PRIVATE_TAG + value, TiffTag.TYPE_SHORT, largestKept));
        }
        entries.add(TiffTestData.entry(TiffTag.GEO_KEY_DIRECTORY, TiffTag.TYPE_SHORT, geoKeys));
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogLayout layout = CogLayout.open(new ByteArrayRangeReader(bytes));

        IfdTable table = layout.ifds().get(0).table();
        IfdEntry smallValue = table.entry(TiffTag.GEO_KEY_DIRECTORY).orElseThrow();
        IfdEntry firstLargeValue = table.entry(FIRST_PRIVATE_TAG).orElseThrow();
        IfdEntry lastLargeValue = table.entry(FIRST_PRIVATE_TAG + fitting).orElseThrow();
        assertThat(smallValue.hasValue()).isTrue();
        assertThat(firstLargeValue.hasValue()).isTrue();
        assertThat(lastLargeValue.hasValue()).isFalse();
    }

    // TileOffsets and TileByteCounts hold SHORT, LONG or LONG8 values
    @ParameterizedTest
    @ValueSource(ints = {TiffTag.TILE_OFFSETS, TiffTag.TILE_BYTE_COUNTS})
    void aTileIndexOfAnotherTypeIsRejected(int tag) {
        long[] twoDoubles = {Double.doubleToRawLongBits(5000), Double.doubleToRawLongBits(6000)};
        TiffTestData.Entry doubles = TiffTestData.entry(tag, TiffTag.TYPE_DOUBLE, twoDoubles);
        List<TiffTestData.Entry> entries = new ArrayList<>(List.of(levelEntries(0, 2)));
        entries.replaceAll(entry -> entry.tag() == tag ? doubles : entry);
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(bytes));

        assertThat(exception.getMessage()).contains("tag " + tag);
    }

    // a width without an element, of a type holding no integer, and of several elements stored out of line
    @ParameterizedTest
    @MethodSource("malformedWidths")
    void aMalformedSizeTagIsRejected(TiffTestData.Entry width) {
        List<TiffTestData.Entry> entries = tiledIfdEntries(5000);
        entries.set(0, width);
        byte[] bytes = TiffTestData.bigTiff(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(bytes));

        assertThat(exception.getMessage()).contains("tag " + TiffTag.IMAGE_WIDTH);
    }

    @Test
    void zeroSamplesPerPixelIsRejected() {
        List<TiffTestData.Entry> entries = tiledIfdEntries(5000);
        entries.add(TiffTestData.entry(TiffTag.SAMPLES_PER_PIXEL, TiffTag.TYPE_SHORT, new long[] {0}));
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(entries.toArray(TiffTestData.Entry[]::new))
                .build();

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(bytes));

        assertThat(exception.getMessage()).contains("0 samples per pixel");
    }

    // the offsets of a BigTIFF are unsigned in the file and signed in a long
    @Test
    void aNegativeIfdOffsetIsRejected() {
        byte[] bytes = TiffTestData.bigTiff(ByteOrder.LITTLE_ENDIAN)
                .ifd(tiledIfd(5000))
                .build();
        int firstIfdOffsetField = 8;
        ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).putLong(firstIfdOffsetField, -1);

        CogVerificationException exception = expectVerificationFailure(new ByteArrayRangeReader(bytes));

        assertThat(exception.getMessage()).contains("IFD offset");
    }

    @Test
    void opensGdalCogWithOverviewPyramid() throws IOException {
        byte[] bytes = Files.readAllBytes(Fixtures.path(Fixtures.COG_DEFLATE));

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.ifds()).hasSizeGreaterThanOrEqualTo(2);
        assertThat(layout.headerEnd()).isPositive();
        assertThat(layout.headerEnd()).isLessThan(bytes.length);
    }

    @Test
    void opensGdalCogWithEmptyFirstTiles() throws IOException {
        byte[] bytes = Files.readAllBytes(Fixtures.path(Fixtures.COG_SPARSE));

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        CogLayout layout = CogLayout.open(reader);

        assertThat(layout.ifds()).hasSize(3);
        assertThat(layout.headerEnd()).isPositive();
        assertThat(layout.headerEnd()).isLessThan(bytes.length);
    }

    @Test
    void rejectsGdalStrippedTiff() throws IOException {
        byte[] bytes = Files.readAllBytes(Fixtures.path(Fixtures.REJECT_STRIPPED));

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.STRIPPED);
    }

    @Test
    void rejectsGdalAppendedOverviews() throws IOException {
        byte[] bytes = Files.readAllBytes(Fixtures.path(Fixtures.REJECT_APPENDED_OVERVIEWS));

        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);

        CogVerificationException exception = expectVerificationFailure(reader);

        assertThat(exception.reason()).isEqualTo(Reason.METADATA_AFTER_TILE_DATA);
    }

    private static byte[] ifdWithBitsPerSample(
            ByteOrder order, boolean bigTiff, long tileOffset, long[] bitsPerSample) {
        return (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(
                        TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.BITS_PER_SAMPLE, TiffTag.TYPE_SHORT, bitsPerSample),
                        TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, new long[] {tileOffset}),
                        TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, TiffTag.TYPE_LONG, new long[] {1024}))
                .build();
    }

    private static byte[] withSelfLoopingChain(byte[] bytes, ByteOrder order, boolean bigTiff) {
        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        TiffHeader header = TiffHeader.read(reader);
        IfdTable table = IfdTable.read(reader, header, header.firstIfdOffset());

        byte[] looping = Arrays.copyOf(bytes, bytes.length);
        ByteBuffer buffer = ByteBuffer.wrap(looping).order(order);
        int nextFieldSize = bigTiff ? 8 : 4;
        int nextFieldOffset = Math.toIntExact(table.offset() + table.tableByteLength() - nextFieldSize);
        if (bigTiff) {
            buffer.putLong(nextFieldOffset, table.offset());
        } else {
            buffer.putInt(nextFieldOffset, Math.toIntExact(table.offset()));
        }
        return looping;
    }

    /**
     * The offset right after the first IFD's table, where {@link TiffTestData} places the next IFD table or the first
     * out-of-line value array.
     */
    private static long ifdTableEnd(byte[] bytes) {
        ByteArrayRangeReader reader = new ByteArrayRangeReader(bytes);
        TiffHeader header = TiffHeader.read(reader);
        IfdTable table = IfdTable.read(reader, header, header.firstIfdOffset());
        return table.offset() + table.tableByteLength();
    }

    private static CogVerificationException expectVerificationFailure(RangeReader reader) {
        try {
            CogLayout.open(reader);
        } catch (CogVerificationException expected) {
            return expected;
        }
        throw new AssertionError("expected CogVerificationException but CogLayout.open() succeeded");
    }

    /**
     * A pyramid of {@code levels} tiled IFDs. The index of the full-resolution level fills the first 64 KB and more:
     * the first tile offsets of the overviews lie past it, in two-element arrays stored out of line in every header
     * flavor. With {@code valuesAfterEachIfd}, the index pushes the overview tables past the first block too.
     */
    private static byte[] pyramidWithLargeIndex(
            ByteOrder order, boolean bigTiff, int levels, boolean valuesAfterEachIfd) {
        TiffTestData file = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);
        if (valuesAfterEachIfd) {
            file.valuesAfterEachIfd();
        }
        file.ifd(levelEntries(0, LARGE_INDEX_TILES));
        for (int level = 1; level < levels; level++) {
            file.ifd(levelEntries(level, 2));
        }
        return file.build();
    }

    /** A level of one row of {@code tiles} tiles, with {@code LONG8} tile offsets and byte counts. */
    private static TiffTestData.Entry[] levelEntries(int level, int tiles) {
        long[] tileOffsets = new long[tiles];
        long[] tileByteCounts = new long[tiles];
        for (int tile = 0; tile < tiles; tile++) {
            tileOffsets[tile] = firstTileOffset(level) + tile * 1024L;
            tileByteCounts[tile] = 1024;
        }
        return new TiffTestData.Entry[] {
            TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256L * tiles}),
            TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
            TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}),
            TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}),
            TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG8, tileOffsets),
            TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, TiffTag.TYPE_LONG8, tileByteCounts)
        };
    }

    /** Where the tile data of {@code level} starts: GDAL writes the coarsest level first. */
    private static long firstTileOffset(int level) {
        return 2_000_000 - level * 1024L;
    }

    private static TiffTestData.Entry[] tiledIfd(long tileOffset) {
        return tiledIfdEntries(tileOffset).toArray(TiffTestData.Entry[]::new);
    }

    /** An image of one tile, as large as the image: its tile arrays hold one element whatever its size. */
    private static TiffTestData.Entry[] tiledIfd(long width, long height, long tileOffset) {
        List<TiffTestData.Entry> entries = new ArrayList<>();
        entries.add(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {width}));
        entries.add(TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {height}));
        entries.add(TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {width}));
        entries.add(TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {height}));
        entries.add(TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, new long[] {tileOffset}));
        entries.add(TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, TiffTag.TYPE_LONG, new long[] {1024}));
        return entries.toArray(TiffTestData.Entry[]::new);
    }

    private static TiffTestData.Entry[] maskIfd(long width, long height, long tileOffset) {
        List<TiffTestData.Entry> entries = new ArrayList<>(List.of(tiledIfd(width, height, tileOffset)));
        entries.add(TiffTestData.entry(TiffTag.NEW_SUBFILE_TYPE, TiffTag.TYPE_LONG, new long[] {4}));
        return entries.toArray(TiffTestData.Entry[]::new);
    }

    /** A one-tile IFD whose tile holds no data, as written by GDAL's {@code SPARSE_OK}: offset and byte count 0. */
    private static TiffTestData.Entry[] emptyTiledIfd() {
        return tiledIfdEntries(0, 0).toArray(TiffTestData.Entry[]::new);
    }

    private static List<TiffTestData.Entry> tiledIfdEntries(long tileOffset) {
        return tiledIfdEntries(tileOffset, 1024);
    }

    private static List<TiffTestData.Entry> tiledIfdEntries(long tileOffset, long tileByteCount) {
        List<TiffTestData.Entry> entries = new ArrayList<>();
        entries.add(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}));
        entries.add(TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}));
        entries.add(TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}));
        entries.add(TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}));
        entries.add(TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, new long[] {tileOffset}));
        entries.add(TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, TiffTag.TYPE_LONG, new long[] {tileByteCount}));
        return entries;
    }

    static Stream<Arguments> flavors() {
        return Stream.of(
                Arguments.of(ByteOrder.LITTLE_ENDIAN, false),
                Arguments.of(ByteOrder.BIG_ENDIAN, false),
                Arguments.of(ByteOrder.LITTLE_ENDIAN, true),
                Arguments.of(ByteOrder.BIG_ENDIAN, true));
    }

    /**
     * Each header flavor with two IFDs, and with 30: the count of a large GDAL COG with masks. Each pyramid comes with
     * the IFD tables first, and with the values after each IFD.
     */
    static Stream<TiffTestData.Entry> malformedWidths() {
        long aDouble = Double.doubleToRawLongBits(256);
        return Stream.of(
                TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_SHORT, new long[0]),
                TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_DOUBLE, new long[] {aDouble}),
                TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256, 256, 256}));
    }

    static Stream<Arguments> pyramids() {
        List<Arguments> arguments = new ArrayList<>();
        for (Arguments flavor : flavors().toList()) {
            Object[] orderAndBigTiff = flavor.get();
            arguments.add(Arguments.of(orderAndBigTiff[0], orderAndBigTiff[1], 2, false));
            arguments.add(Arguments.of(orderAndBigTiff[0], orderAndBigTiff[1], 30, false));
            arguments.add(Arguments.of(orderAndBigTiff[0], orderAndBigTiff[1], 2, true));
            arguments.add(Arguments.of(orderAndBigTiff[0], orderAndBigTiff[1], 30, true));
        }
        return arguments.stream();
    }
}
