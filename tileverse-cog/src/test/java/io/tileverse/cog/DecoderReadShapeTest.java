/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.cog.TiffDecoding.Opened;
import io.tileverse.io.ByteRange;
import java.awt.Rectangle;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Holds a window decode to fetching the window's tiles, whole, and nothing else from the tile data area.
 *
 * <p>The counter records raw file offsets under the reader stack. The header, the directory and every tag value come
 * from the synthetic prefix, which leaves whole tiles as the only reads allowed at or past
 * {@link CogLayout#headerEnd()}.
 */
class DecoderReadShapeTest {

    private static final Rectangle REQUESTED_WINDOW = new Rectangle(200, 200, 300, 300);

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
    void eachTileIsFetchedOnceWhole(String fixtureName) throws Exception {
        Opened opened = TiffDecoding.openFixture(fixtureName);
        CogIfd ifd = opened.fullResolutionIfd();
        TileWindow window = TileWindow.of(ifd, REQUESTED_WINDOW);
        SyntheticTiff synthetic =
                SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));

        int readsBeforeDecode = opened.counting().recorded().size();
        TiffDecoding.decodeWindow(synthetic, opened.stack());

        List<String> decodeReads = tileDataReadsSince(opened, readsBeforeDecode);
        List<String> windowTiles = asKeys(synthetic.tileRanges());

        assertThat(windowTiles).isNotEmpty();
        assertThat(decodeReads)
                .as("each of the window's tiles must be fetched once, whole, and nothing else")
                .containsExactlyInAnyOrderElementsOf(windowTiles);
    }

    @ParameterizedTest
    @MethodSource("codecFixtures")
    void tilesComeInOneBatchedCall(String fixtureName) throws Exception {
        Opened opened = TiffDecoding.openFixture(fixtureName);
        CogIfd ifd = opened.fullResolutionIfd();
        TileWindow window = TileWindow.of(ifd, REQUESTED_WINDOW);
        SyntheticTiff synthetic =
                SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));

        int callsBeforeDecode = opened.counting().calls();
        TiffDecoding.decodeWindow(synthetic, opened.stack());

        assertThat(opened.counting().calls() - callsBeforeDecode)
                .as("the whole window costs one round trip regardless of how many tiles it spans")
                .isEqualTo(1);
    }

    @Test
    void uncompressedRowsCostOneCall() throws Exception {
        byte[] bytes = PixelTiffTestData.image(300, 300).tiles(128, 128).build();
        Opened opened = TiffDecoding.open(bytes);
        TileWindow window = TileWindow.of(opened.fullResolutionIfd(), REQUESTED_WINDOW);
        SyntheticTiff synthetic =
                SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));

        int callsBeforeDecode = opened.counting().calls();
        int readsBeforeDecode = opened.counting().recorded().size();
        TiffDecoding.decodeWindow(synthetic, opened.stack());

        assertThat(opened.counting().calls() - callsBeforeDecode)
                .as("an uncompressed tile only partly inside the image is read one row at a time")
                .isEqualTo(1);
        assertThat(tileDataReadsSince(opened, readsBeforeDecode))
                .containsExactlyInAnyOrderElementsOf(asKeys(synthetic.tileRanges()));
    }

    @ParameterizedTest
    @MethodSource("codecFixtures")
    void windowTilesLieInTileData(String fixtureName) throws Exception {
        Opened opened = TiffDecoding.openFixture(fixtureName);
        TileWindow window = TileWindow.of(opened.fullResolutionIfd(), REQUESTED_WINDOW);
        SyntheticTiff synthetic =
                SyntheticTiff.window(opened.layout(), window, opened.index().locate(window));

        for (ByteRange range : synthetic.tileRanges()) {
            assertThat(range.offset())
                    .as("a tile read this test would otherwise not see")
                    .isGreaterThanOrEqualTo(opened.layout().headerEnd());
        }
    }

    /** Every read recorded after the given point that lands in the tile data area, as {@code offset:length} keys. */
    private static List<String> tileDataReadsSince(Opened opened, int firstRead) {
        return opened.counting().recorded().stream()
                .skip(firstRead)
                .filter(read -> read[0] >= opened.layout().headerEnd())
                .map(read -> read[0] + ":" + read[1])
                .toList();
    }

    private static List<String> asKeys(List<ByteRange> ranges) {
        return ranges.stream()
                .map(range -> range.offset() + ":" + range.length())
                .toList();
    }
}
