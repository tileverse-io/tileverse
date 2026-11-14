/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.Storage;
import io.tileverse.storage.StorageException;
import io.tileverse.storage.StorageFactory;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageReader;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageReaderSpi;
import java.awt.Rectangle;
import java.awt.image.BufferedImage;
import java.awt.image.Raster;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.stream.Stream;
import javax.imageio.ImageReadParam;
import javax.imageio.stream.ImageInputStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CogImageTest {

    private static final int TILE_SIZE = 256;

    private CogImage image;

    @AfterEach
    void closeImage() throws IOException {
        if (image != null) {
            image.close();
        }
    }

    @Test
    void levelsDescribeThePyramidLargestFirst() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());

        assertThat(image.levels())
                .containsExactly(
                        new CogImage.Level(0, 1024, 1024, TILE_SIZE, TILE_SIZE, false),
                        new CogImage.Level(1, 512, 512, TILE_SIZE, TILE_SIZE, false),
                        new CogImage.Level(2, 256, 256, TILE_SIZE, TILE_SIZE, false));
    }

    // the replacement has the size of the original: only its version tells the two apart
    @Test
    void aReplacedFileIsReadAnew(@TempDir Path directory) throws IOException {
        byte[] original = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        byte[] replacement = withProjectedCode(original, 32633, 32634);
        Path file = directory.resolve("scene.tif");
        String uri = file.toUri().toString();
        Files.write(file, original);
        try (CogImage first = CogImage.open(uri, new Properties())) {
            assertThat(first.summary().epsgCode()).hasValue(32633);
        }
        Files.write(file, replacement);
        Files.setLastModifiedTime(file, FileTime.from(Instant.now().plusSeconds(5)));

        image = CogImage.open(uri, new Properties());

        assertThat(image.summary().epsgCode()).hasValue(32634);
    }

    @Test
    void everyLevelOfAMaskedFileHasAMask() {
        image = CogImage.open(fileUri(Fixtures.COG_MASKED), new Properties());

        assertThat(image.levels()).isNotEmpty().allMatch(CogImage.Level::hasMask);
    }

    @Test
    void summarizesTheFullImage() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());

        CogImageSummary summary = image.summary();

        assertThat(summary.bands()).isEqualTo(3);
        assertThat(summary.sampleType()).isEqualTo("Byte");
        assertThat(summary.compressionName()).isEqualTo("Deflate");
        assertThat(summary.geoKeys()).isTrue();
        assertThat(summary.epsgCode()).hasValue(32633);
        assertThat(summary.pixelSize()).contains(new CogImageSummary.PixelSize(1, 1));
    }

    @ParameterizedTest
    @MethodSource("compressions")
    void namesTheCompression(String fixture, String name) {
        image = CogImage.open(fileUri(fixture), new Properties());

        assertThat(image.summary().compressionName()).isEqualTo(name);
    }

    static Stream<Arguments> compressions() {
        return Stream.of(
                Arguments.of(Fixtures.COG_LZW, "LZW"),
                Arguments.of(Fixtures.COG_JPEG, "JPEG"),
                Arguments.of(Fixtures.COG_ZSTD, "ZSTD"),
                Arguments.of(Fixtures.COG_NONE, "None"),
                Arguments.of(Fixtures.COG_BIGTIFF, "Deflate"));
    }

    @Test
    void summaryReadsNothingAfterOpen() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(file));
        image = CogImage.open(counting);
        int readsAfterOpening = counting.calls();

        CogImageSummary first = image.summary();

        assertThat(counting.calls())
                .as("the walk loads the tag values of the summary")
                .isEqualTo(readsAfterOpening);
        assertThat(image.summary()).isSameAs(first);
    }

    @Test
    void aSecondOpenOfTheObjectReadsNothing() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        CountingRangeReader first = new CountingRangeReader(new ByteArrayRangeReader(file));
        CogImage.open(first).close();
        CountingRangeReader second =
                new CountingRangeReader(new ByteArrayRangeReader(file), first.getSourceIdentifier());

        image = CogImage.open(second);

        assertThat(second.calls()).as("the layout comes from the cache").isZero();
        assertThat(image.levels()).hasSize(3);
    }

    @Test
    void theTileIndexOutlivesTheImage() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        Rectangle pixels = new Rectangle(200, 400, 300, 300);
        CountingRangeReader first = new CountingRangeReader(new ByteArrayRangeReader(file));
        try (CogImage opened = CogImage.open(first)) {
            decode(opened.window(0, pixels));
        }
        CountingRangeReader second =
                new CountingRangeReader(new ByteArrayRangeReader(file), first.getSourceIdentifier());
        image = CogImage.open(second);
        CogWindow window = image.window(0, pixels);

        decode(window);

        assertThat(second.calls()).as("the tiles alone are read").isEqualTo(1);
        assertThat(second.recorded())
                .extracting(read -> read[0] + ":" + read[1])
                .containsExactlyInAnyOrderElementsOf(window.tileRanges().stream()
                        .map(range -> range.offset() + ":" + range.length())
                        .toList());
    }

    @Test
    void anotherObjectWalksItsOwnFile() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        CogImage.open(new CountingRangeReader(new ByteArrayRangeReader(file))).close();
        CountingRangeReader other = new CountingRangeReader(new ByteArrayRangeReader(file));

        image = CogImage.open(other);

        assertThat(other.calls()).isPositive();
    }

    @Test
    void aClosedImageHasNoSummary() throws IOException {
        CogImage closed = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());
        closed.close();

        assertThatThrownBy(closed::summary).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aWindowDecodesToTheSamePixelsAsTheWholeFile() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        image = CogImage.open(new ByteArrayRangeReader(file));
        Rectangle pixels = new Rectangle(200, 400, 300, 300);

        BufferedImage window = decode(image.window(0, pixels));
        BufferedImage whole = TiffDecoding.referenceDecode(file);

        assertThat(window.getWidth()).isEqualTo(pixels.width);
        assertThat(window.getHeight()).isEqualTo(pixels.height);
        for (int y = 0; y < pixels.height; y += 7) {
            for (int x = 0; x < pixels.width; x += 7) {
                assertThat(window.getRGB(x, y))
                        .as("pixel %d,%d", pixels.x + x, pixels.y + y)
                        .isEqualTo(whole.getRGB(pixels.x + x, pixels.y + y));
            }
        }
    }

    @Test
    void aWindowCoversTheWholeTilesUnderIt() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());

        CogWindow window = image.window(0, new Rectangle(200, 400, 300, 300));

        assertThat(window.tileRanges()).as("tile columns 0-1 and rows 1-2").hasSize(4);
        assertThat(window.sourceRegion())
                .as("the window inside a TIFF starting at tile column 0, row 1")
                .isEqualTo(new Rectangle(200, 400 - TILE_SIZE, 300, 300));
    }

    @Test
    void aWindowIsClampedToItsLevel() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());

        CogWindow window = image.window(1, new Rectangle(400, 400, 500, 500));

        assertThat(window.sourceRegion()).isEqualTo(new Rectangle(400 - TILE_SIZE, 400 - TILE_SIZE, 112, 112));
    }

    @Test
    void aWindowMissingItsLevelIsRejected() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());
        Rectangle pastTheLevel = new Rectangle(2000, 2000, 10, 10);

        assertThatThrownBy(() -> image.window(0, pastTheLevel)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void anUnknownLevelIsRejected() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());
        Rectangle pixels = new Rectangle(0, 0, 10, 10);

        assertThatThrownBy(() -> image.window(3, pixels)).isInstanceOf(IndexOutOfBoundsException.class);
    }

    @Test
    void maskWindowCoversSamePixels() {
        image = CogImage.open(fileUri(Fixtures.COG_MASKED), new Properties());
        Rectangle pixels = new Rectangle(200, 400, 300, 300);

        CogImage.WindowAndMask windows = image.windowAndMask(0, pixels);
        CogWindow imageWindow = windows.pixels();
        CogWindow maskWindow = windows.mask().orElseThrow();

        assertThat(maskWindow.sourceRegion()).isEqualTo(imageWindow.sourceRegion());
        assertThat(maskWindow.tileRanges()).isNotEmpty().doesNotContainAnyElementsOf(imageWindow.tileRanges());
    }

    @Test
    void noMaskWindowWithoutAMask() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());

        assertThat(image.windowAndMask(0, new Rectangle(0, 0, 10, 10)).mask()).isEmpty();
    }

    @Test
    void aWindowAndItsMaskFetchTogether() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_MASKED);
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(file));
        image = CogImage.open(counting);
        CogImage.WindowAndMask windows = image.windowAndMask(0, new Rectangle(200, 400, 300, 300));
        int callsBefore = counting.calls();

        decode(windows.pixels());
        decode(windows.mask().orElseThrow());

        assertThat(counting.calls() - callsBefore)
                .as("the first tile read fetches the image tiles and the mask tiles together")
                .isEqualTo(1);
    }

    @Test
    void anOverviewWindowReadsNothingOfTheFullResolutionLevel() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        List<long[]> fullResolutionExtents = fullResolutionExtents(file);
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(file));
        image = CogImage.open(counting);
        CogImage.Level overview = image.levels().get(2);
        Rectangle wholeOverview = new Rectangle(0, 0, (int) overview.width(), (int) overview.height());
        // A client reads the metadata first. The block read for it holds every IFD of this small file, the full
        // resolution index arrays included; the property under test is what the window reads beyond that.
        readMetadata(image);

        int readsBefore = counting.recorded().size();
        decode(image.window(overview.index(), wholeOverview));

        List<long[]> reads =
                counting.recorded().subList(readsBefore, counting.recorded().size());
        assertThat(reads).as("the overview tiles must be read").isNotEmpty();
        for (long[] read : reads) {
            for (long[] extent : fullResolutionExtents) {
                assertThat(intersects(read, extent))
                        .as(
                                "read [%d, %d) must stay clear of the full resolution level's [%d, %d)",
                                read[0], read[0] + read[1], extent[0], extent[1])
                        .isFalse();
            }
        }
    }

    static Stream<String> decodedFixtures() {
        return Stream.of(
                Fixtures.COG_NONE,
                Fixtures.COG_DEFLATE,
                Fixtures.COG_LZW,
                Fixtures.COG_JPEG,
                Fixtures.COG_ZSTD,
                Fixtures.COG_BIGTIFF,
                Fixtures.COG_UINT16,
                Fixtures.COG_FLOAT32,
                Fixtures.COG_PALETTE,
                Fixtures.COG_PLANAR);
    }

    @ParameterizedTest
    @MethodSource("decodedFixtures")
    void readEqualsReferenceDecode(String fixture) throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(fixture);
        image = CogImage.open(new ByteArrayRangeReader(file));
        Rectangle window = middleHalfOf(image.levels().get(0));

        Raster raster = image.window(0, window).read();

        assertThat(raster.getBounds()).isEqualTo(window);
        assertSamePixels(raster, regionOf(TiffDecoding.referenceRaster(file, 0), window));
    }

    @Test
    void readClampsToTheLevel() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_UINT16);
        image = CogImage.open(new ByteArrayRangeReader(file));
        CogImage.Level level = image.levels().get(0);
        int width = (int) level.width();
        int height = (int) level.height();
        Rectangle reachingOutside = new Rectangle(width - 10, height - 10, 50, 50);

        Raster raster = image.window(0, reachingOutside).read();

        Rectangle clamped = new Rectangle(width - 10, height - 10, 10, 10);
        assertThat(raster.getBounds()).isEqualTo(clamped);
        assertSamePixels(raster, regionOf(TiffDecoding.referenceRaster(file, 0), clamped));
    }

    @Test
    void windowMissingTheLevelFails() {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());
        Rectangle outside = new Rectangle(5000, 5000, 10, 10);

        assertThatThrownBy(() -> image.window(0, outside))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("x=5000,y=5000,width=10,height=10")
                .hasMessageContaining("1024 x 1024");
    }

    @Test
    void readOfAnOverview() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        image = CogImage.open(new ByteArrayRangeReader(file));
        CogImage.Level overview = image.levels().get(1);
        Rectangle wholeOverview = new Rectangle(0, 0, (int) overview.width(), (int) overview.height());

        Raster raster = image.window(overview.index(), wholeOverview).read();

        assertThat(raster.getBounds()).isEqualTo(wholeOverview);
        assertSamePixels(raster, TiffDecoding.referenceRaster(file, 1));
    }

    @Test
    void readDecodesTheMask() throws IOException {
        image = CogImage.open(fileUri(Fixtures.COG_MASKED), new Properties());
        Rectangle window = new Rectangle(0, 0, 900, 800);
        CogWindow maskWindow = image.windowAndMask(0, window).mask().orElseThrow();

        Raster mask = maskWindow.read();

        assertThat(mask.getBounds()).isEqualTo(window);
        assertThat(mask.getSample(400, 300, 0)).as("inside the opaque area").isNotZero();
        assertThat(mask.getSample(100, 100, 0)).as("outside the opaque area").isZero();
    }

    static Stream<Arguments> sparseFixtures() {
        return Stream.of(Arguments.of(Fixtures.COG_SPARSE, 0), Arguments.of(Fixtures.COG_SPARSE_NODATA, 255));
    }

    // The top-left tile of a sparse fixture holds no data. The decoder fills it with the nodata value of the file.
    @ParameterizedTest
    @MethodSource("sparseFixtures")
    void readOfDataLessTilesIsNodata(String fixture, int nodata) throws IOException {
        image = CogImage.open(fileUri(fixture), new Properties());
        CogWindow window = image.window(0, new Rectangle(0, 0, 64, 64));

        Raster raster = window.read();

        assertThat(window.tileRanges()).as("the window has no tile to fetch").isEmpty();
        for (int band = 0; band < raster.getNumBands(); band++) {
            assertThat(samplesOf(raster, band)).as("band %d", band).containsOnly(nodata);
        }
    }

    @Test
    void readFailsWithTheStorageError() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        RangeReader source = mock(RangeReader.class, delegatesTo(new ByteArrayRangeReader(file)));
        image = CogImage.open(source);
        CogWindow window = image.window(0, new Rectangle(200, 400, 300, 300));
        StorageException unavailable = new StorageException("503 Slow Down");
        doThrow(unavailable).when(source).readRanges(anyList());
        doThrow(unavailable).when(source).readRange(anyLong(), anyInt(), any(ByteBuffer.class));

        assertThatThrownBy(window::read).isSameAs(unavailable);
    }

    // Threads reading a window for the first time at once share one fetch of its tiles.
    @Test
    void firstReadsAtOnceFetchOnce() throws Exception {
        CountingRangeReader counting =
                new CountingRangeReader(new ByteArrayRangeReader(TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE)));
        image = CogImage.open(counting);
        CogWindow window = image.window(0, new Rectangle(200, 400, 300, 300));
        int callsBefore = counting.calls();
        CountDownLatch start = new CountDownLatch(1);
        List<CompletableFuture<Raster>> reads = new ArrayList<>();
        for (int thread = 0; thread < 8; thread++) {
            reads.add(CompletableFuture.supplyAsync(() -> {
                awaitUninterruptibly(start);
                return readUnchecked(window);
            }));
        }

        start.countDown();

        Raster first = reads.get(0).get();
        for (CompletableFuture<Raster> read : reads) {
            assertSamePixels(read.get(), first);
        }
        assertThat(counting.calls() - callsBefore).as("storage calls of the reads").isEqualTo(1);
    }

    @Test
    void readTwiceGivesTheSamePixels() throws IOException {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());
        CogWindow window = image.window(0, new Rectangle(200, 400, 300, 300));

        Raster first = window.read();
        Raster second = window.read();
        CompletableFuture<Raster> third = CompletableFuture.supplyAsync(() -> readUnchecked(window));
        CompletableFuture<Raster> fourth = CompletableFuture.supplyAsync(() -> readUnchecked(window));

        assertSamePixels(second, first);
        assertSamePixels(third.join(), first);
        assertSamePixels(fourth.join(), first);
    }

    @Test
    void theMetadataStreamDescribesTheFullResolutionImage() throws IOException {
        image = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());

        TIFFImageReader reader = newTiffReader();
        try (ImageInputStream input = image.openMetadataStream()) {
            reader.setInput(input);

            assertThat(reader.getWidth(0)).isEqualTo(1024);
            assertThat(reader.getHeight(0)).isEqualTo(1024);
            assertThat(reader.getImageMetadata(0)).isNotNull();
        } finally {
            reader.dispose();
        }
    }

    @Test
    void closingTheImageClosesItsSource() throws IOException {
        CloseRecordingRangeReader source = new CloseRecordingRangeReader(
                new ByteArrayRangeReader(TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE)));
        CogImage opened = CogImage.open(source);

        opened.close();

        assertThat(source.closed()).isTrue();
    }

    @Test
    void aClosedImageOpensNoWindow() throws IOException {
        CogImage closed = CogImage.open(fileUri(Fixtures.COG_DEFLATE), new Properties());
        closed.close();
        Rectangle pixels = new Rectangle(0, 0, 10, 10);

        assertThatThrownBy(() -> closed.window(0, pixels)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(closed::openMetadataStream).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void aFileThatIsNotACogIsRejectedAndItsSourceClosed() throws IOException {
        CloseRecordingRangeReader source = new CloseRecordingRangeReader(
                new ByteArrayRangeReader(TiffDecoding.fixtureBytes(Fixtures.REJECT_STRIPPED)));

        assertThatThrownBy(() -> CogImage.open(source)).isInstanceOf(CogVerificationException.class);
        assertThat(source.closed()).isTrue();
    }

    @Test
    void opensOverAReaderOfAStorage() throws IOException {
        Path fixture = Fixtures.path(Fixtures.COG_DEFLATE);

        try (Storage storage = StorageFactory.open(fixture.getParent().toUri(), new Properties());
                CogImage opened = CogImage.open(
                        storage.openRangeReader(fixture.getFileName().toString()))) {
            assertThat(opened.levels()).hasSize(3);
        }
    }

    private static BufferedImage decode(CogWindow window) throws IOException {
        TIFFImageReader reader = newTiffReader();
        try (ImageInputStream input = window.openStream()) {
            reader.setInput(input);
            ImageReadParam param = reader.getDefaultReadParam();
            param.setSourceRegion(window.sourceRegion());
            return reader.read(0, param);
        } finally {
            reader.dispose();
        }
    }

    private static Raster readUnchecked(CogWindow window) {
        try {
            return window.read();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static Rectangle middleHalfOf(CogImage.Level level) {
        int width = (int) level.width();
        int height = (int) level.height();
        return new Rectangle(width / 4, height / 4, width / 2, height / 2);
    }

    /** The pixels of {@code region} in a raster of the whole image, at their place in the image. */
    private static Raster regionOf(Raster whole, Rectangle region) {
        return whole.createChild(region.x, region.y, region.width, region.height, region.x, region.y, null);
    }

    private static void assertSamePixels(Raster actual, Raster expected) {
        assertThat(actual.getWidth()).isEqualTo(expected.getWidth());
        assertThat(actual.getHeight()).isEqualTo(expected.getHeight());
        assertThat(actual.getNumBands()).isEqualTo(expected.getNumBands());
        for (int band = 0; band < expected.getNumBands(); band++) {
            assertThat(samplesOf(actual, band)).as("band %d", band).isEqualTo(samplesOf(expected, band));
        }
    }

    /** The samples as doubles: an int would hide a wrong fraction of a floating point sample. */
    private static double[] samplesOf(Raster raster, int band) {
        double[] samples = null;
        return raster.getSamples(
                raster.getMinX(), raster.getMinY(), raster.getWidth(), raster.getHeight(), band, samples);
    }

    private static void readMetadata(CogImage image) throws IOException {
        TIFFImageReader reader = newTiffReader();
        try (ImageInputStream input = image.openMetadataStream()) {
            reader.setInput(input);
            reader.getImageMetadata(0);
        } finally {
            reader.dispose();
        }
    }

    /** The file extents owned by the full resolution level: its two index arrays and the span of its tile data. */
    private static List<long[]> fullResolutionExtents(byte[] file) {
        TiffDecoding.Opened opened = TiffDecoding.open(file);
        CogIfd fullResolution = opened.fullResolutionIfd();
        List<long[]> extents = new ArrayList<>();
        addArrayExtent(extents, fullResolution.tileOffsets());
        addArrayExtent(extents, fullResolution.tileByteCounts());

        Rectangle wholeLevel = new Rectangle(0, 0, (int) fullResolution.width(), (int) fullResolution.height());
        TileWindow wholeLevelTiles = TileWindow.of(fullResolution, wholeLevel);
        List<ByteRange> tiles = opened.index().locate(wholeLevelTiles).ranges();
        long firstTile = tiles.stream().mapToLong(ByteRange::offset).min().orElseThrow();
        long lastTile = tiles.stream().mapToLong(ByteRange::end).max().orElseThrow();
        extents.add(new long[] {firstTile, lastTile});
        return extents;
    }

    private static void addArrayExtent(List<long[]> extents, CogIfd.ArrayRef array) {
        if (array.inline() == null) {
            long length = array.count() * TiffTag.typeSize(array.type());
            extents.add(new long[] {array.position(), array.position() + length});
        }
    }

    private static boolean intersects(long[] read, long[] extent) {
        long readEnd = read[0] + read[1];
        return read[0] < extent[1] && extent[0] < readEnd;
    }

    /** The little-endian file with the code of its projected CRS key replaced: the same size, another summary. */
    private static byte[] withProjectedCode(byte[] file, int code, int replacement) {
        ByteBuffer key = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN);
        key.putShort((short) 3072).putShort((short) 0).putShort((short) 1).putShort((short) code);
        int keyStart = indexOf(file, key.array());
        byte[] replaced = file.clone();
        ByteBuffer.wrap(replaced).order(ByteOrder.LITTLE_ENDIAN).putShort(keyStart + 6, (short) replacement);
        return replaced;
    }

    private static int indexOf(byte[] bytes, byte[] pattern) {
        for (int start = 0; start <= bytes.length - pattern.length; start++) {
            if (Arrays.equals(bytes, start, start + pattern.length, pattern, 0, pattern.length)) {
                return start;
            }
        }
        throw new IllegalStateException("the file does not hold the bytes looked for");
    }

    private static String fileUri(String fixture) {
        Path path = Fixtures.path(fixture);
        return path.toUri().toString();
    }

    private static TIFFImageReader newTiffReader() throws IOException {
        return (TIFFImageReader) new TIFFImageReaderSpi().createReaderInstance();
    }

    /** A decorator recording whether it was closed. */
    private static final class CloseRecordingRangeReader implements RangeReader {

        private final RangeReader delegate;
        private boolean closed;

        CloseRecordingRangeReader(RangeReader delegate) {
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
        public BatchReadResult readRanges(List<RangeRequest> requests) {
            return delegate.readRanges(requests);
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
