/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import java.awt.Rectangle;
import java.util.List;
import org.junit.jupiter.api.Test;

class TileWindowTest {

    private static final long TILE_SIZE = 256;
    private static final int TILES_ACROSS = 5;
    private static final int TILES_DOWN = 3;
    private static final long IMAGE_WIDTH = TILES_ACROSS * TILE_SIZE;
    private static final long IMAGE_HEIGHT = TILES_DOWN * TILE_SIZE;

    @Test
    void tileIndicesAreRowMajorForTheCoveringTileBox() {
        CogIfd ifd = chunkyIfd(1);
        Rectangle requested = new Rectangle(300, 100, 300, 300);

        TileWindow window = TileWindow.of(ifd, requested);

        assertThat(window.minTileX()).isEqualTo(1);
        assertThat(window.maxTileX()).isEqualTo(2);
        assertThat(window.minTileY()).isZero();
        assertThat(window.maxTileY()).isEqualTo(1);
        assertThat(window.tileIndices()).containsExactly(1L, 2L, 6L, 7L);
    }

    @Test
    void requestedRectangleIsClampedPastTheFarImageEdge() {
        CogIfd ifd = chunkyIfd(1);
        Rectangle requested = new Rectangle(1200, 700, 200, 200);

        TileWindow window = TileWindow.of(ifd, requested);

        assertThat(window.pixelBounds()).isEqualTo(new Rectangle(1200, 700, 80, 68));
        assertThat(window.tileIndices()).containsExactly(14L);
    }

    @Test
    void requestedRectangleIsClampedBeforeTheImageOrigin() {
        CogIfd ifd = chunkyIfd(1);
        Rectangle requested = new Rectangle(-50, -50, 100, 100);

        TileWindow window = TileWindow.of(ifd, requested);

        assertThat(window.pixelBounds()).isEqualTo(new Rectangle(0, 0, 50, 50));
        assertThat(window.tileIndices()).containsExactly(0L);
    }

    @Test
    void requestedRectangleFullyOutsideImageBoundsYieldsNoTiles() {
        CogIfd ifd = chunkyIfd(1);
        Rectangle requested = new Rectangle(2000, 2000, 100, 100);

        TileWindow window = TileWindow.of(ifd, requested);

        assertThat(window.pixelBounds().isEmpty()).isTrue();
        assertThat(window.tileIndices()).isEmpty();
    }

    // pixel coordinates are ints: a wider level is read up to their limit
    @Test
    void aWindowIsClampedToTheIntRange() {
        CogIfd wide = ifd(3_000_000_000L, IMAGE_HEIGHT, TILE_SIZE, TILE_SIZE, 1, 1, dummyArrayRef(), dummyArrayRef());
        Rectangle requested = new Rectangle(Integer.MAX_VALUE - 100, 0, 200, 100);

        TileWindow window = TileWindow.of(wide, requested);

        assertThat(window.pixelBounds()).isEqualTo(new Rectangle(Integer.MAX_VALUE - 100, 0, 100, 100));
        assertThat(window.tileIndices()).containsExactly(8_388_607L);
    }

    @Test
    void planarConfigurationTwoRepeatsSpatialTilesPerSamplePlane() {
        CogIfd ifd = planarIfd(3);
        Rectangle requested = new Rectangle(300, 100, 300, 300);

        TileWindow window = TileWindow.of(ifd, requested);

        assertThat(window.tileIndices()).containsExactly(1L, 2L, 6L, 7L, 16L, 17L, 21L, 22L, 31L, 32L, 36L, 37L);
    }

    private static CogIfd chunkyIfd(int samplesPerPixel) {
        return ifd(
                IMAGE_WIDTH, IMAGE_HEIGHT, TILE_SIZE, TILE_SIZE, samplesPerPixel, 1, dummyArrayRef(), dummyArrayRef());
    }

    private static CogIfd planarIfd(int samplesPerPixel) {
        return ifd(
                IMAGE_WIDTH, IMAGE_HEIGHT, TILE_SIZE, TILE_SIZE, samplesPerPixel, 2, dummyArrayRef(), dummyArrayRef());
    }

    private static CogIfd.ArrayRef dummyArrayRef() {
        return new CogIfd.ArrayRef(TiffTag.TYPE_LONG, 1, -1, new long[] {0});
    }

    private static CogIfd ifd(
            long width,
            long height,
            long tileWidth,
            long tileHeight,
            int samplesPerPixel,
            int planarConfiguration,
            CogIfd.ArrayRef tileOffsets,
            CogIfd.ArrayRef tileByteCounts) {
        IfdTable emptyTable = new IfdTable(0, List.of(), 0, 0);
        return new CogIfd(
                0,
                width,
                height,
                tileWidth,
                tileHeight,
                samplesPerPixel,
                planarConfiguration,
                0,
                emptyTable,
                tileOffsets,
                tileByteCounts);
    }
}
