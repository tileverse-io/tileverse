/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import java.awt.Rectangle;
import java.awt.image.Raster;
import java.io.File;
import java.io.IOException;
import java.nio.file.Path;
import javax.imageio.ImageIO;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;

/** Runs alone: it changes the process-wide cache settings of {@link ImageIO}. */
@Isolated
class CogWindowTest {

    // ImageIO caches a stream it creates in a temporary file by default; a read must write none.
    @Test
    void readWritesNoCacheFile(@TempDir Path cacheDirectory) throws IOException {
        boolean usedCache = ImageIO.getUseCache();
        File previousDirectory = ImageIO.getCacheDirectory();
        ImageIO.setUseCache(true);
        ImageIO.setCacheDirectory(cacheDirectory.toFile());
        try (CogImage image = CogImage.open(new ByteArrayRangeReader(TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE)))) {

            Raster raster = image.window(0, new Rectangle(200, 400, 300, 300)).read();

            assertThat(raster.getWidth()).isEqualTo(300);
            assertThat(cacheDirectory).isEmptyDirectory();
        } finally {
            ImageIO.setUseCache(usedCache);
            ImageIO.setCacheDirectory(previousDirectory);
        }
    }
}
