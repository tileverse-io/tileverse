/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.cache.Cache;
import io.tileverse.io.ByteRange;
import java.awt.Rectangle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@SuppressWarnings("java:S5778") // the lambdas build the arguments of the call under test inline
class TileIndexTest {

    private static final int TILE_SIZE = 256;

    /** The tile columns of the wide level: about three rows of tiles fit one chunk of the index. */
    private static final int WIDE_LEVEL_TILES_ACROSS = 300;

    /** 90,000 tiles: 88 chunks in each array, more than one batch reads. */
    private static final int WIDE_LEVEL_TILES_DOWN = 300;

    /** Where the tiles of the wide level start, past its index arrays. */
    private static final long WIDE_LEVEL_FIRST_TILE_OFFSET = 1_000_000;

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineLongArraysRoundTrip(ByteOrder order, boolean bigTiff) {
        long[] tileOffsets = {100_000, 100_100, 100_200, 100_300};
        long[] tileByteCounts = {1000, 2000, 3000, 4000};
        Fixture fixture = openFixture(order, bigTiff, TiffTag.TYPE_LONG, tileOffsets, tileByteCounts);

        assertThat(fixture.ifd().tileOffsets().inline()).isNull();
        assertThat(fixture.ifd().tileByteCounts().inline()).isNull();
        assertRoundTrips(fixture, tileOffsets, tileByteCounts);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineLong8ArraysRoundTrip(ByteOrder order, boolean bigTiff) {
        long[] tileOffsets = {5_000_000_000L, 5_000_000_100L, 5_000_000_200L, 5_000_000_300L};
        long[] tileByteCounts = {10_000, 20_000, 30_000, 40_000};
        Fixture fixture = openFixture(order, bigTiff, TiffTag.TYPE_LONG8, tileOffsets, tileByteCounts);

        assertThat(fixture.ifd().tileOffsets().inline()).isNull();
        assertThat(fixture.ifd().tileByteCounts().inline()).isNull();
        assertRoundTrips(fixture, tileOffsets, tileByteCounts);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void outOfLineShortCountsRoundTrip(ByteOrder order, boolean bigTiff) {
        long[] tileOffsets = {300_000, 310_000, 320_000, 330_000, 340_000};
        long[] tileByteCounts = {111, 222, 333, 444, 555};
        Fixture fixture =
                openFixture(order, bigTiff, TiffTag.TYPE_LONG, tileOffsets, TiffTag.TYPE_SHORT, tileByteCounts);

        assertThat(fixture.ifd().tileByteCounts().inline()).isNull();
        assertRoundTrips(fixture, tileOffsets, tileByteCounts);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void inlineArraysRoundTrip(ByteOrder order, boolean bigTiff) {
        long[] tileOffsets = {123_456};
        long[] tileByteCounts = {7890};
        Fixture fixture = openFixture(order, bigTiff, TiffTag.TYPE_LONG, tileOffsets, tileByteCounts);

        assertThat(fixture.ifd().tileOffsets().inline()).isNotNull();
        assertThat(fixture.ifd().tileByteCounts().inline()).isNotNull();
        assertRoundTrips(fixture, tileOffsets, tileByteCounts);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void inlineArraysReadNothing(ByteOrder order, boolean bigTiff) {
        long[] tileOffsets = {123_456};
        long[] tileByteCounts = {7890};
        Fixture fixture = openFixture(order, bigTiff, TiffTag.TYPE_LONG, tileOffsets, tileByteCounts);
        int callsAfterOpen = fixture.counting().calls();

        assertRoundTrips(fixture, tileOffsets, tileByteCounts);

        assertThat(fixture.counting().calls()).isEqualTo(callsAfterOpen);
    }

    @Test
    void aClearedCacheReadsAgain() {
        long[] tileOffsets = {400_000, 401_000};
        long[] tileByteCounts = {1111, 2222};
        Fixture fixture = openFixture(ByteOrder.LITTLE_ENDIAN, false, TiffTag.TYPE_LONG, tileOffsets, tileByteCounts);
        TileWindow wholeLevel = wholeLevel(fixture.ifd());

        TileLocations firstRead = fixture.index().locate(wholeLevel);
        int callsAfterFirstRead = fixture.counting().calls();
        TileLocations repeatRead = fixture.index().locate(wholeLevel);
        int callsAfterRepeatRead = fixture.counting().calls();
        fixture.chunks().invalidateAll();
        TileLocations readAfterClear = fixture.index().locate(wholeLevel);
        int callsAfterClear = fixture.counting().calls();

        assertThat(firstRead.offsets()).containsExactly(tileOffsets);
        assertThat(repeatRead.offsets()).containsExactly(tileOffsets);
        assertThat(readAfterClear.offsets()).containsExactly(tileOffsets);
        assertThat(callsAfterRepeatRead)
                .as("a cached lookup must not reach the file again")
                .isEqualTo(callsAfterFirstRead);
        assertThat(callsAfterClear)
                .as("a lookup after a clear must reach the file again: the index holds no state of its own")
                .isGreaterThan(callsAfterRepeatRead);
    }

    @Test
    void rangesSkipTilesWithNoData() {
        long[] tileOffsets = {5000, 6000};
        long[] tileByteCounts = {1024, 0};
        Fixture fixture = openFixture(ByteOrder.LITTLE_ENDIAN, false, TiffTag.TYPE_LONG, tileOffsets, tileByteCounts);

        TileLocations located = fixture.index().locate(wholeLevel(fixture.ifd()));

        assertThat(located.ranges()).containsExactly(new ByteRange(5000, 1024));
    }

    @Test
    void aLookupFetchesWholeChunks() {
        Fixture fixture = open(wideLevelBytes());
        TileWindow window = tileWindow(fixture.ifd(), 10, 1, 2, 3);
        int readsBefore = fixture.counting().recorded().size();

        fixture.index().locate(window);

        assertThat(recordedSince(fixture, readsBefore))
                .containsExactlyInAnyOrder(
                        chunkRange(fixture.ifd().tileOffsets(), 0),
                        chunkRange(fixture.ifd().tileByteCounts(), 0));
    }

    // Three rows of tiles in one chunk: read tile by tile, the index would cost a round trip per row.
    @Test
    void aWindowReadsItsIndexAtOnce() {
        Fixture fixture = open(wideLevelBytes());
        TileWindow window = tileWindow(fixture.ifd(), 10, 1, 2, 3);
        int callsBefore = fixture.counting().calls();

        TileLocations located = fixture.index().locate(window);

        assertThat(fixture.counting().calls() - callsBefore).isEqualTo(1);
        assertLocatesWideLevelTiles(located, window);
    }

    @Test
    void aChunkServesTheWindowsOfItsRows() {
        Fixture fixture = open(wideLevelBytes());
        fixture.index().locate(tileWindow(fixture.ifd(), 10, 1, 2, 3));
        int callsBefore = fixture.counting().calls();

        // the tiles 310 to 1001 of the level lie in the first chunk of each array
        TileLocations located = fixture.index().locate(tileWindow(fixture.ifd(), 100, 1, 2, 3));

        assertThat(fixture.counting().calls()).isEqualTo(callsBefore);
        assertLocatesWideLevelTiles(located, tileWindow(fixture.ifd(), 100, 1, 2, 3));
    }

    // Two windows far apart in the level, as an image window and the window of its mask lie in two IFDs.
    @Test
    void windowsShareOneIndexBatch() {
        Fixture fixture = open(wideLevelBytes());
        TileWindow upper = tileWindow(fixture.ifd(), 10, 1, 2, 3);
        TileWindow lower = tileWindow(fixture.ifd(), 200, 290, 2, 3);
        int callsBefore = fixture.counting().calls();

        List<TileLocations> located = fixture.index().locate(List.of(upper, lower));

        assertThat(fixture.counting().calls() - callsBefore).isEqualTo(1);
        assertLocatesWideLevelTiles(located.get(0), upper);
        assertLocatesWideLevelTiles(located.get(1), lower);
    }

    // One tile column over the 300 rows: 88 chunks in each array, read in several batches.
    @Test
    void aTallWindowReadsItsChunksInBatches() {
        Fixture fixture = open(wideLevelBytes());
        TileWindow window = tileWindow(fixture.ifd(), 5, 0, 1, WIDE_LEVEL_TILES_DOWN);
        int callsBefore = fixture.counting().calls();

        TileLocations located = fixture.index().locate(window);

        assertThat(rangesPerCallSince(fixture, callsBefore))
                .hasSizeGreaterThan(1)
                .allMatch(chunks -> chunks <= TileIndex.MAX_CHUNKS_PER_BATCH);
        assertLocatesWideLevelTiles(located, window);
    }

    @Test
    void anotherIndexOfTheFileReadsNothing() {
        Fixture fixture = open(wideLevelBytes());
        TileWindow window = tileWindow(fixture.ifd(), 10, 1, 2, 3);
        fixture.index().locate(window);
        TileIndex another = new TileIndex(fixture.counting(), fixture.header(), fixture.chunks());
        int callsBefore = fixture.counting().calls();

        TileLocations located = another.locate(window);

        assertThat(fixture.counting().calls()).isEqualTo(callsBefore);
        assertLocatesWideLevelTiles(located, window);
    }

    @Test
    void seededChunksReadNothingLater() {
        // the index of a level of 1,000 tiles lies in the first block of the file, read by the walk
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(smallLevelBytes()));
        HeaderBlocks blocks = new HeaderBlocks(counting);
        CogLayout layout = CogLayout.open(blocks);
        TileIndex index = new TileIndex(counting, layout.header(), chunksOf(counting));
        TileWindow window = tileWindow(layout.ifds().get(0), 10, 1, 2, 3);

        index.seed(layout, blocks);
        int callsBefore = counting.calls();
        TileLocations located = index.locate(window);

        assertThat(counting.calls()).as("the first block holds the whole index").isEqualTo(callsBefore);
        assertLocatesWideLevelTiles(located, window);
    }

    @Test
    void anArrayCutByTheEndOfTheFileIsRejected() {
        long[] tileOffsets = {100_000, 100_100, 100_200, 100_300};
        long[] tileByteCounts = {1000, 2000, 3000, 4000};
        byte[] whole = levelBytes(
                ByteOrder.LITTLE_ENDIAN, false, 1, TiffTag.TYPE_LONG, tileOffsets, TiffTag.TYPE_LONG, tileByteCounts);
        Fixture wholeFixture = open(whole);
        long offsetsStart = wholeFixture.ifd().tileOffsets().position();
        Fixture cut = open(Arrays.copyOf(whole, Math.toIntExact(offsetsStart + 8)));

        assertThatThrownBy(() -> cut.index().locate(wholeLevel(cut.ifd())))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("ends past the end of the file");
    }

    private static List<Integer> rangesPerCallSince(Fixture fixture, int callsBefore) {
        List<Integer> rangesPerCall = fixture.counting().rangesPerCall();
        return rangesPerCall.subList(callsBefore, rangesPerCall.size());
    }

    private static List<long[]> recordedSince(Fixture fixture, int readsBefore) {
        List<long[]> recorded = fixture.counting().recorded();
        return recorded.subList(readsBefore, recorded.size());
    }

    /** The file range of chunk {@code chunk} of {@code array}, as {@code [offset, length]}. */
    private static long[] chunkRange(CogIfd.ArrayRef array, int chunk) {
        int typeSize = TiffTag.typeSize(array.type());
        long firstElement = (long) chunk * TileIndex.CHUNK_ELEMENTS;
        long elements = Math.min(TileIndex.CHUNK_ELEMENTS, array.count() - firstElement);
        return new long[] {array.position() + firstElement * typeSize, elements * typeSize};
    }

    private static void assertRoundTrips(Fixture fixture, long[] tileOffsets, long[] tileByteCounts) {
        TileLocations located = fixture.index().locate(wholeLevel(fixture.ifd()));

        assertThat(located.offsets()).containsExactly(tileOffsets);
        assertThat(located.byteCounts()).containsExactly(tileByteCounts);
    }

    private static void assertLocatesWideLevelTiles(TileLocations located, TileWindow window) {
        List<Long> tileIndices = window.tileIndices();
        long[] expectedOffsets = new long[tileIndices.size()];
        long[] expectedByteCounts = new long[tileIndices.size()];
        for (int tile = 0; tile < tileIndices.size(); tile++) {
            expectedOffsets[tile] = wideLevelOffset(tileIndices.get(tile));
            expectedByteCounts[tile] = wideLevelByteCount(tileIndices.get(tile));
        }
        assertThat(located.offsets()).containsExactly(expectedOffsets);
        assertThat(located.byteCounts()).containsExactly(expectedByteCounts);
    }

    /** The window over {@code columns} by {@code rows} tiles, from the tile at {@code column}, {@code row}. */
    private static TileWindow tileWindow(CogIfd ifd, int column, int row, int columns, int rows) {
        Rectangle pixels = new Rectangle(column * TILE_SIZE, row * TILE_SIZE, columns * TILE_SIZE, rows * TILE_SIZE);
        return TileWindow.of(ifd, pixels);
    }

    private static TileWindow wholeLevel(CogIfd ifd) {
        Rectangle pixels = new Rectangle(0, 0, Math.toIntExact(ifd.width()), Math.toIntExact(ifd.height()));
        return TileWindow.of(ifd, pixels);
    }

    private static Fixture openFixture(
            ByteOrder order, boolean bigTiff, int type, long[] tileOffsets, long[] tileByteCounts) {
        return openFixture(order, bigTiff, type, tileOffsets, type, tileByteCounts);
    }

    /** Opens one row of tiles, one tile for each element of the arrays. */
    private static Fixture openFixture(
            ByteOrder order,
            boolean bigTiff,
            int offsetsType,
            long[] tileOffsets,
            int byteCountsType,
            long[] tileByteCounts) {
        byte[] bytes = levelBytes(order, bigTiff, 1, offsetsType, tileOffsets, byteCountsType, tileByteCounts);
        return open(bytes);
    }

    /** Opens a file over a counting reader of its own, with the chunks of that reader's identity. */
    private static Fixture open(byte[] bytes) {
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(bytes));
        CogLayout layout = CogLayout.open(counting);
        Cache<TileIndex.ChunkKey, long[]> chunks = chunksOf(counting);
        TileIndex index = new TileIndex(counting, layout.header(), chunks);
        return new Fixture(layout.ifds().get(0), layout.header(), index, counting, chunks);
    }

    private static Cache<TileIndex.ChunkKey, long[]> chunksOf(CountingRangeReader counting) {
        return CogCaches.tileIndexOf(SourceIdentity.of(counting));
    }

    /**
     * A classic little-endian TIFF of one level of {@value #WIDE_LEVEL_TILES_ACROSS} by {@value #WIDE_LEVEL_TILES_DOWN}
     * tiles, with LONG index arrays.
     */
    private static byte[] wideLevelBytes() {
        int tileCount = WIDE_LEVEL_TILES_ACROSS * WIDE_LEVEL_TILES_DOWN;
        long[] tileOffsets = new long[tileCount];
        long[] tileByteCounts = new long[tileCount];
        for (int tile = 0; tile < tileCount; tile++) {
            tileOffsets[tile] = wideLevelOffset(tile);
            tileByteCounts[tile] = wideLevelByteCount(tile);
        }
        return levelBytes(
                ByteOrder.LITTLE_ENDIAN,
                false,
                WIDE_LEVEL_TILES_DOWN,
                TiffTag.TYPE_LONG,
                tileOffsets,
                TiffTag.TYPE_LONG,
                tileByteCounts);
    }

    /** A classic little-endian TIFF of one level of 100 by 10 tiles, with LONG index arrays of 4 KB each. */
    private static byte[] smallLevelBytes() {
        int tileCount = 100 * 10;
        long[] tileOffsets = new long[tileCount];
        long[] tileByteCounts = new long[tileCount];
        for (int tile = 0; tile < tileCount; tile++) {
            tileOffsets[tile] = wideLevelOffset(tile);
            tileByteCounts[tile] = wideLevelByteCount(tile);
        }
        return levelBytes(
                ByteOrder.LITTLE_ENDIAN, false, 10, TiffTag.TYPE_LONG, tileOffsets, TiffTag.TYPE_LONG, tileByteCounts);
    }

    private static long wideLevelOffset(long tileIndex) {
        return WIDE_LEVEL_FIRST_TILE_OFFSET + tileIndex * 10;
    }

    private static long wideLevelByteCount(long tileIndex) {
        return 1 + tileIndex % 1000;
    }

    /** A TIFF of one level, {@code tilesDown} rows of tiles holding the elements of the arrays. */
    private static byte[] levelBytes(
            ByteOrder order,
            boolean bigTiff,
            int tilesDown,
            int offsetsType,
            long[] tileOffsets,
            int byteCountsType,
            long[] tileByteCounts) {
        long tilesAcross = tileOffsets.length / tilesDown;
        TiffTestData file = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);
        return file.ifd(
                        TiffTestData.entry(
                                TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {tilesAcross * TILE_SIZE}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {tilesDown * TILE_SIZE}),
                        TiffTestData.entry(TiffTag.TILE_WIDTH, TiffTag.TYPE_LONG, new long[] {TILE_SIZE}),
                        TiffTestData.entry(TiffTag.TILE_LENGTH, TiffTag.TYPE_LONG, new long[] {TILE_SIZE}),
                        TiffTestData.entry(TiffTag.TILE_OFFSETS, offsetsType, tileOffsets),
                        TiffTestData.entry(TiffTag.TILE_BYTE_COUNTS, byteCountsType, tileByteCounts))
                .build();
    }

    private record Fixture(
            CogIfd ifd,
            TiffHeader header,
            TileIndex index,
            CountingRangeReader counting,
            Cache<TileIndex.ChunkKey, long[]> chunks) {}

    static Stream<Arguments> flavors() {
        return Stream.of(
                Arguments.of(ByteOrder.LITTLE_ENDIAN, false),
                Arguments.of(ByteOrder.BIG_ENDIAN, false),
                Arguments.of(ByteOrder.LITTLE_ENDIAN, true),
                Arguments.of(ByteOrder.BIG_ENDIAN, true));
    }
}
