/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.cog.TiffDecoding.Opened;
import io.tileverse.io.ByteRange;
import it.geosolutions.imageio.plugins.tiff.TIFFField;
import java.awt.Rectangle;
import java.awt.image.BufferedImage;
import java.awt.image.Raster;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;
import javax.imageio.metadata.IIOMetadata;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@SuppressWarnings("java:S5778") // the lambdas build the arguments of the call under test inline
class SyntheticTiffTest {

    /**
     * Spans a 2x2 block of the 256 pixel tiles of the 1024x1024 fixtures, off the tile grid: the decode covers the
     * whole block, and only the requested rectangle inside it is compared.
     */
    private static final Rectangle REQUESTED_WINDOW = new Rectangle(200, 200, 300, 300);

    /** JPEG is lossy: samples are compared with this much slack rather than exactly. */
    private static final int JPEG_SAMPLE_TOLERANCE = 2;

    private static final int TYPE_ASCII = 2;
    private static final int TAG_IMAGE_DESCRIPTION = 270;
    private static final int TAG_GEO_KEY_DIRECTORY = 34735;
    private static final int TAG_MODEL_PIXEL_SCALE = 33550;
    private static final int TAG_MODEL_TIEPOINT = 33922;
    private static final int TAG_GDAL_NODATA = 42113;
    private static final int PROJECTED_CS_TYPE_GEO_KEY = 3072;

    /** Any offset a real sub-directory pointer might hold; nothing dereferences it here. */
    private static final int SOME_OFFSET_IN_THE_SOURCE = 8;

    /** Tile (0,0) of a 2x2 grid, first in row-major order. */
    private static final int TOP_LEFT_TILE = 0;

    /** Tile (1,0) of a 2x2 grid, second in row-major order. */
    private static final int TOP_RIGHT_TILE = 1;

    static Stream<String> codecFixtures() {
        return Stream.of(
                Fixtures.COG_NONE,
                Fixtures.COG_DEFLATE,
                Fixtures.COG_LZW,
                Fixtures.COG_JPEG,
                Fixtures.COG_ZSTD,
                Fixtures.COG_BIGTIFF,
                Fixtures.COG_NODATA);
    }

    @ParameterizedTest
    @MethodSource("codecFixtures")
    void windowDecodesToTheSamePixelsAsTheWholeFile(String fixtureName) throws Exception {
        byte[] bytes = TiffDecoding.fixtureBytes(fixtureName);
        Opened opened = TiffDecoding.open(bytes);
        CogIfd ifd = opened.fullResolutionIfd();
        SyntheticTiff synthetic = windowOf(opened, REQUESTED_WINDOW);

        BufferedImage decoded = TiffDecoding.decodeWindow(synthetic, opened.stack());

        assertThat(decoded.getWidth()).isEqualTo(synthetic.sourceBounds().width);
        assertThat(decoded.getHeight()).isEqualTo(synthetic.sourceBounds().height);
        assertPixelsMatch(
                decoded,
                synthetic.sourceBounds(),
                TiffDecoding.referenceDecode(bytes),
                clampToImage(REQUESTED_WINDOW, ifd),
                toleranceFor(fixtureName));
    }

    @Test
    void aPyramidWindowSpansSeveralTiles() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        TileWindow window = TileWindow.of(opened.fullResolutionIfd(), REQUESTED_WINDOW);

        assertThat(window.tileIndices())
                .as("the round trip is only meaningful if the window covers more than one tile")
                .hasSize(4);
    }

    // The view covers the whole tiles under the window, and its tile offsets point past the prefix.
    @Test
    void windowViewShiftsTileOffsets() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        CogIfd ifd = opened.fullResolutionIfd();
        TileWindow window = TileWindow.of(ifd, REQUESTED_WINDOW);
        SyntheticTiff synthetic =
                SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));

        Prefix prefix = Prefix.of(synthetic);
        long prefixLength = synthetic.prefixLength();

        assertThat(synthetic.sourceBounds()).isEqualTo(new Rectangle(0, 0, 512, 512));
        assertThat(prefix.value(TiffTag.IMAGE_WIDTH)).isEqualTo(512);
        assertThat(prefix.value(TiffTag.IMAGE_LENGTH)).isEqualTo(512);
        assertThat(prefix.value(TiffTag.TILE_WIDTH)).isEqualTo(ifd.tileWidth());
        assertThat(prefix.value(TiffTag.TILE_LENGTH)).isEqualTo(ifd.tileHeight());
        assertThat(prefix.table().entry(TiffTag.NEW_SUBFILE_TYPE)).isEmpty();

        List<Long> writtenOffsets = prefix.values(TiffTag.TILE_OFFSETS);
        List<Long> writtenByteCounts = prefix.values(TiffTag.TILE_BYTE_COUNTS);
        TileLocations located = opened.index().locate(window);
        assertThat(writtenOffsets).hasSize(located.count());
        for (int tile = 0; tile < located.count(); tile++) {
            assertThat(writtenOffsets.get(tile)).isEqualTo(located.offsets()[tile] + prefixLength);
            assertThat(writtenByteCounts.get(tile)).isEqualTo(located.byteCounts()[tile]);
        }
    }

    @Test
    void writtenPrefixIsBigTiffInTheSourceByteOrderWithSortedEntries() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        SyntheticTiff synthetic = windowOf(opened, REQUESTED_WINDOW);

        Prefix prefix = Prefix.of(synthetic);

        assertThat(prefix.header().bigTiff()).isTrue();
        assertThat(prefix.header().byteOrder())
                .isEqualTo(opened.layout().header().byteOrder());
        assertThat(prefix.table().nextIfdOffset()).isZero();
        assertThat(prefix.tags()).isSorted();
        assertThat(synthetic.prefixLength()).isEqualTo(synthetic.prefix().length);
    }

    @Test
    void bigTiffSourceKeepsItsTileIndexTypesUsable() throws Exception {
        byte[] bytes = TiffDecoding.fixtureBytes(Fixtures.COG_BIGTIFF);
        Opened opened = TiffDecoding.open(bytes);
        SyntheticTiff synthetic = windowOf(opened, REQUESTED_WINDOW);

        Prefix prefix = Prefix.of(synthetic);

        assertThat(prefix.entry(TiffTag.TILE_OFFSETS).type()).isEqualTo(TiffTag.TYPE_LONG8);
        assertThat(prefix.entry(TiffTag.TILE_BYTE_COUNTS).type()).isEqualTo(TiffTag.TYPE_LONG8);
    }

    @Test
    void windowViewSkipsNothingSmallEnoughToCopy() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_JPEG);
        SyntheticTiff synthetic = windowOf(opened, REQUESTED_WINDOW);

        Set<Integer> copied = new HashSet<>(Prefix.of(synthetic).tags());

        assertThat(copied)
                .as("the JPEG tables and colorimetry the decoder needs must come across")
                .contains(347, 530, 532)
                .contains(TAG_GEO_KEY_DIRECTORY, TAG_MODEL_PIXEL_SCALE, TAG_MODEL_TIEPOINT);
    }

    @Test
    void metadataViewKeepsGeoreferencing() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        CogIfd ifd = opened.fullResolutionIfd();
        SyntheticTiff view = SyntheticTiff.metadataView(opened.layout(), ifd);

        IIOMetadata metadata = TiffDecoding.readMetadata(view, opened.stack());

        assertThat(TiffDecoding.readWidth(view, opened.stack())).isEqualTo((int) ifd.width());
        assertThat(view.sourceBounds()).isEqualTo(new Rectangle(0, 0, (int) ifd.width(), (int) ifd.height()));
        assertThat(TiffDecoding.tiffField(metadata, TAG_MODEL_PIXEL_SCALE)).isNotNull();
        assertThat(TiffDecoding.tiffField(metadata, TAG_MODEL_TIEPOINT)).isNotNull();
        assertThat(TiffDecoding.geoKey(metadata, PROJECTED_CS_TYPE_GEO_KEY)).hasValue(32633);
    }

    @Test
    void metadataViewKeepsNoData() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_NODATA);
        SyntheticTiff view = SyntheticTiff.metadataView(opened.layout(), opened.fullResolutionIfd());

        IIOMetadata metadata = TiffDecoding.readMetadata(view, opened.stack());
        TIFFField noData = TiffDecoding.tiffField(metadata, TAG_GDAL_NODATA);

        assertThat(noData).isNotNull();
        String noDataText = noData.getAsString(0);
        assertThat(noDataText.trim()).isEqualTo("0");
    }

    @Test
    void readingTheMetadataViewTouchesTheFileNoFurther() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        SyntheticTiff view = SyntheticTiff.metadataView(opened.layout(), opened.fullResolutionIfd());

        int callsAfterBuilding = opened.counting().calls();
        TiffDecoding.readMetadata(view, opened.stack());

        assertThat(opened.counting().calls())
                .as("the prefix holds every tag value, and parsing it must reach the file for none of them")
                .isEqualTo(callsAfterBuilding);
    }

    @Test
    void aWindowOffTheImageIsRejected() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        CogIfd ifd = opened.fullResolutionIfd();
        TileWindow window = TileWindow.of(ifd, new Rectangle(5000, 5000, 100, 100));

        assertThatThrownBy(() -> SyntheticTiff.window(
                        opened.layout(), window, opened.index().locate(window)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("covers no tile");
    }

    @Test
    void metadataViewDeclaresADummyTilePair() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        SyntheticTiff view = SyntheticTiff.metadataView(opened.layout(), opened.fullResolutionIfd());

        Prefix prefix = Prefix.of(view);

        assertThat(prefix.values(TiffTag.TILE_OFFSETS)).containsExactly(0L);
        assertThat(prefix.values(TiffTag.TILE_BYTE_COUNTS)).containsExactly(0L);
        assertThat(view.tileRanges()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"LITTLE_ENDIAN", "BIG_ENDIAN"})
    void handBuiltGradientWindowDecodesToTheSamePixels(String byteOrderName) throws Exception {
        ByteOrder byteOrder = "BIG_ENDIAN".equals(byteOrderName) ? ByteOrder.BIG_ENDIAN : ByteOrder.LITTLE_ENDIAN;
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .byteOrder(byteOrder)
                .build();
        Opened opened = TiffDecoding.open(bytes);
        Rectangle requested = new Rectangle(100, 100, 100, 100);
        SyntheticTiff synthetic = windowOf(opened, requested);

        BufferedImage decoded = TiffDecoding.decodeWindow(synthetic, opened.stack());
        BufferedImage reference = TiffDecoding.referenceDecode(bytes);

        assertThat(synthetic.sourceBounds()).isEqualTo(new Rectangle(0, 0, 256, 256));
        assertHasVaryingSamples(reference, requested);
        assertPixelsMatch(decoded, synthetic.sourceBounds(), reference, requested, 0);
    }

    @Test
    void windowAtTheImageBorderClipsToThePartialEdgeTile() throws Exception {
        byte[] bytes = PixelTiffTestData.image(300, 300).tiles(128, 128).build();
        Opened opened = TiffDecoding.open(bytes);
        Rectangle requested = new Rectangle(200, 200, 300, 300);
        SyntheticTiff synthetic = windowOf(opened, requested);

        BufferedImage decoded = TiffDecoding.decodeWindow(synthetic, opened.stack());

        assertThat(synthetic.sourceBounds()).isEqualTo(new Rectangle(128, 128, 172, 172));
        assertThat(decoded.getWidth()).isEqualTo(172);
        assertThat(decoded.getHeight()).isEqualTo(172);
        assertPixelsMatch(
                decoded,
                synthetic.sourceBounds(),
                TiffDecoding.referenceDecode(bytes),
                new Rectangle(200, 200, 100, 100),
                0);
    }

    @Test
    void separatePlanesDecodeThroughTheWindowView() throws Exception {
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .separatePlanes()
                .build();
        Opened opened = TiffDecoding.open(bytes);
        Rectangle requested = new Rectangle(100, 100, 100, 100);
        SyntheticTiff synthetic = windowOf(opened, requested);

        BufferedImage decoded = TiffDecoding.decodeWindow(synthetic, opened.stack());
        BufferedImage reference = TiffDecoding.referenceDecode(bytes);

        assertThat(synthetic.tileRanges()).hasSize(12);
        assertHasVaryingSamples(reference, requested);
        assertPixelsMatch(decoded, synthetic.sourceBounds(), reference, requested, 0);
    }

    @Test
    void tagsWhoseValueIsAFileOffsetAreNotCopied() throws Exception {
        byte[] plausibleOffset = ByteBuffer.allocate(4)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putInt(SOME_OFFSET_IN_THE_SOURCE)
                .array();
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .extraEntry(TiffTag.SUB_IFDS, TiffTag.TYPE_LONG, plausibleOffset)
                .extraEntry(TiffTag.EXIF_IFD, TiffTag.TYPE_LONG, plausibleOffset)
                .extraEntry(TiffTag.GPS_INFO_IFD, TiffTag.TYPE_LONG, plausibleOffset)
                .build();
        Opened opened = TiffDecoding.open(bytes);
        Rectangle requested = new Rectangle(0, 0, 256, 256);
        SyntheticTiff synthetic = windowOf(opened, requested);

        assertThat(Prefix.of(synthetic).tags())
                .as("their values are offsets into the source, meaningless once the file is prefixed")
                .doesNotContain(TiffTag.SUB_IFDS, TiffTag.EXIF_IFD, TiffTag.GPS_INFO_IFD);
        assertGradientMatches(
                TiffDecoding.decodeWindow(synthetic, opened.stack()), synthetic.sourceBounds(), requested);
    }

    @ParameterizedTest
    @ValueSource(ints = {TOP_LEFT_TILE, TOP_RIGHT_TILE})
    void aTileWithNoDataUnderDeflateDecodesAsZeros(int emptyTile) throws Exception {
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .deflate()
                .sparseTile(emptyTile)
                .build();
        Opened opened = TiffDecoding.open(bytes);
        SyntheticTiff synthetic = windowOf(opened, new Rectangle(0, 0, 256, 256));

        BufferedImage decoded = TiffDecoding.decodeWindow(synthetic, opened.stack());

        assertThat(synthetic.tileRanges())
                .as("a tile with no data has no bytes to fetch")
                .hasSize(3);
        Rectangle bounds = synthetic.sourceBounds();
        for (int tile = 0; tile < 4; tile++) {
            Rectangle region = tileOfTwoByTwoGrid(tile);
            if (tile == emptyTile) {
                assertAllSamplesZero(decoded, bounds, region);
            } else {
                assertGradientMatches(decoded, bounds, region);
            }
        }
    }

    @Test
    void undecodableEmptyTileIsRejected() {
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .sparseTile(TOP_RIGHT_TILE)
                .build();
        Opened opened = TiffDecoding.open(bytes);
        TileWindow window = TileWindow.of(opened.fullResolutionIfd(), new Rectangle(0, 0, 256, 256));

        assertThatThrownBy(() -> SyntheticTiff.window(
                        opened.layout(), window, opened.index().locate(window)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("tile 1")
                .hasMessageContaining("declares no data");
    }

    @Test
    void aWindowClearOfTheTileWithNoDataIsAcceptedUnderTheSameCodec() throws Exception {
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .sparseTile(TOP_RIGHT_TILE)
                .build();
        Opened opened = TiffDecoding.open(bytes);
        Rectangle leftHalf = new Rectangle(0, 0, 128, 256);
        SyntheticTiff synthetic = windowOf(opened, leftHalf);

        assertThat(synthetic.sourceBounds()).isEqualTo(leftHalf);
        assertGradientMatches(TiffDecoding.decodeWindow(synthetic, opened.stack()), leftHalf, leftHalf);
    }

    @Test
    void oversizedTagIsSkippedAndTheWindowStillDecodes() throws Exception {
        byte[] hugeDescription = new byte[2 * 1024 * 1024];
        Arrays.fill(hugeDescription, (byte) 'x');
        hugeDescription[hugeDescription.length - 1] = 0;
        byte[] bytes = PixelTiffTestData.image(256, 256)
                .tiles(128, 128)
                .extraEntry(TAG_IMAGE_DESCRIPTION, TYPE_ASCII, hugeDescription)
                .build();
        Opened opened = TiffDecoding.open(bytes);
        Rectangle requested = new Rectangle(0, 0, 256, 256);
        SyntheticTiff synthetic = windowOf(opened, requested);

        assertThat(hugeDescription).hasSizeGreaterThan(CogLayout.MAX_LOADED_VALUE_BYTES);
        assertThat(Prefix.of(synthetic).tags()).doesNotContain(TAG_IMAGE_DESCRIPTION);
        assertThat(synthetic.prefixLength()).isLessThan(CogLayout.MAX_LOADED_VALUE_BYTES);
        assertPixelsMatch(
                TiffDecoding.decodeWindow(synthetic, opened.stack()),
                synthetic.sourceBounds(),
                TiffDecoding.referenceDecode(bytes),
                requested,
                0);
    }

    @Test
    void tileRangesAreFileRanges() throws Exception {
        Opened opened = TiffDecoding.openFixture(Fixtures.COG_DEFLATE);
        CogIfd ifd = opened.fullResolutionIfd();
        TileWindow window = TileWindow.of(ifd, REQUESTED_WINDOW);
        SyntheticTiff synthetic =
                SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));

        assertThat(synthetic.tileRanges())
                .isEqualTo(opened.index().locate(window).ranges());
        for (ByteRange range : synthetic.tileRanges()) {
            assertThat(range.offset()).isGreaterThanOrEqualTo(opened.layout().headerEnd());
        }
    }

    private static SyntheticTiff windowOf(Opened opened, Rectangle requested) {
        CogIfd ifd = opened.fullResolutionIfd();
        TileWindow window = TileWindow.of(ifd, requested);
        return SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));
    }

    /** The pixels of a tile of the 2x2 grid of 128-pixel tiles, numbered in row-major order. */
    private static Rectangle tileOfTwoByTwoGrid(int tile) {
        return new Rectangle((tile % 2) * 128, (tile / 2) * 128, 128, 128);
    }

    private static int toleranceFor(String fixtureName) {
        return Fixtures.COG_JPEG.equals(fixtureName) ? JPEG_SAMPLE_TOLERANCE : 0;
    }

    private static Rectangle clampToImage(Rectangle requested, CogIfd ifd) {
        return requested.intersection(new Rectangle(0, 0, (int) ifd.width(), (int) ifd.height()));
    }

    private static void assertPixelsMatch(
            BufferedImage decoded, Rectangle decodedBounds, BufferedImage reference, Rectangle region, int tolerance) {
        Raster decodedRaster = decoded.getRaster();
        Raster referenceRaster = reference.getRaster();
        assertThat(decodedRaster.getNumBands()).isEqualTo(referenceRaster.getNumBands());

        for (int y = region.y; y < region.y + region.height; y++) {
            for (int x = region.x; x < region.x + region.width; x++) {
                for (int band = 0; band < referenceRaster.getNumBands(); band++) {
                    int actual = decodedRaster.getSample(x - decodedBounds.x, y - decodedBounds.y, band);
                    int expected = referenceRaster.getSample(x, y, band);
                    assertThat(Math.abs(actual - expected))
                            .as("sample at (%d,%d) band %d: expected %d but was %d", x, y, band, expected, actual)
                            .isLessThanOrEqualTo(tolerance);
                }
            }
        }
    }

    /** Asserts the decoded raster holds {@link PixelTiffTestData#sampleAt} over a region in source pixels. */
    private static void assertGradientMatches(BufferedImage decoded, Rectangle decodedBounds, Rectangle region) {
        Raster raster = decoded.getRaster();
        for (int y = region.y; y < region.y + region.height; y++) {
            for (int x = region.x; x < region.x + region.width; x++) {
                for (int band = 0; band < raster.getNumBands(); band++) {
                    assertThat(raster.getSample(x - decodedBounds.x, y - decodedBounds.y, band))
                            .as("sample at (%d,%d) band %d", x, y, band)
                            .isEqualTo(PixelTiffTestData.sampleAt(x, y, band));
                }
            }
        }
    }

    private static void assertAllSamplesZero(BufferedImage decoded, Rectangle decodedBounds, Rectangle region) {
        Raster raster = decoded.getRaster();
        for (int y = region.y; y < region.y + region.height; y++) {
            for (int x = region.x; x < region.x + region.width; x++) {
                for (int band = 0; band < raster.getNumBands(); band++) {
                    assertThat(raster.getSample(x - decodedBounds.x, y - decodedBounds.y, band))
                            .as("sample at (%d,%d) band %d", x, y, band)
                            .isZero();
                }
            }
        }
    }

    /** Guards the comparison itself: over a region of equal samples, a decode of the wrong tiles would still pass. */
    private static void assertHasVaryingSamples(BufferedImage image, Rectangle region) {
        Set<Integer> samples = new HashSet<>();
        for (int y = region.y; y < region.y + region.height; y++) {
            for (int x = region.x; x < region.x + region.width; x++) {
                samples.add(image.getRaster().getSample(x, y, 0));
            }
        }
        assertThat(samples).hasSizeGreaterThan(1);
    }

    /** The synthetic prefix, parsed back with the engine's own readers for inspection. */
    private record Prefix(TiffHeader header, IfdTable table, ByteArrayRangeReader reader) {

        static Prefix of(SyntheticTiff synthetic) {
            ByteArrayRangeReader reader = new ByteArrayRangeReader(synthetic.prefix());
            TiffHeader header = TiffHeader.read(reader);
            IfdTable table = IfdTable.read(reader, header, header.firstIfdOffset());
            return new Prefix(header, table, reader);
        }

        IfdEntry entry(int tag) {
            return table.entry(tag).orElseThrow();
        }

        List<Integer> tags() {
            return table.entries().stream().map(IfdEntry::tag).toList();
        }

        long value(int tag) {
            return entry(tag).asLong(0, header.byteOrder());
        }

        List<Long> values(int tag) {
            IfdEntry entry = entry(tag);
            List<Long> values = new ArrayList<>();
            for (int element = 0; element < entry.count(); element++) {
                values.add(elementAt(entry, element));
            }
            return values;
        }

        private long elementAt(IfdEntry entry, int element) {
            if (entry.isInline(header.bigTiff())) {
                return entry.asLong(element, header.byteOrder());
            }
            int elementSize = TiffTag.typeSize(entry.type());
            long offset = entry.valueOrOffset() + (long) element * elementSize;
            ByteBuffer buffer = reader.readRange(offset, elementSize).flip().order(header.byteOrder());
            return elementSize == 8 ? buffer.getLong() : Integer.toUnsignedLong(buffer.getInt());
        }
    }
}
