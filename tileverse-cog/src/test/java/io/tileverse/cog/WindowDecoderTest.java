/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.cog.CogWindow.WindowDecoder;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageReaderSpi;
import java.awt.Rectangle;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import javax.imageio.ImageIO;
import javax.imageio.spi.ImageReaderSpi;
import javax.imageio.stream.ImageInputStream;
import org.junit.jupiter.api.Test;

class WindowDecoderTest {

    @Test
    void noCapableReaderFails() {
        List<ImageReaderSpi> noCandidate = List.of();

        assertThatThrownBy(() -> WindowDecoder.providerFor(noCandidate))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("it.geosolutions.imageio-ext:imageio-ext-tiff")
                .hasMessageContaining("https://repo.osgeo.org/repository/release/");
    }

    // Another provider comes first among the candidates: the choice is by provider, not by position.
    @Test
    void imageioExtReaderIsPreferred() {
        ImageReaderSpi other = providerOfAnotherPlugin();
        ImageReaderSpi imageioExt = new TIFFImageReaderSpi();

        ImageReaderSpi chosen = WindowDecoder.providerFor(List.of(other, imageioExt));

        assertThat(chosen).isSameAs(imageioExt);
    }

    @Test
    void anotherReaderServesAlone() {
        ImageReaderSpi other = providerOfAnotherPlugin();

        ImageReaderSpi chosen = WindowDecoder.providerFor(List.of(other));

        assertThat(chosen).isSameAs(other);
    }

    @Test
    void candidatesAreTiffReaders() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        try (CogImage image = CogImage.open(new ByteArrayRangeReader(file));
                ImageInputStream stream = image.window(0, new Rectangle(0, 0, 10, 10)).openStream()) {

            List<ImageReaderSpi> candidates = WindowDecoder.tiffProvidersAccepting(stream);

            assertThat(candidates).isNotEmpty().allMatch(WindowDecoderTest::readsTiff);
            assertThat(candidates).anyMatch(TIFFImageReaderSpi.class::isInstance);
            assertThat(stream.getStreamPosition()).as("stream position after the probes").isZero();
        }
    }

    private static boolean readsTiff(ImageReaderSpi provider) {
        return Arrays.stream(provider.getFormatNames()).anyMatch("tiff"::equalsIgnoreCase);
    }

    /**
     * A provider from outside imageio-ext. Not the TIFF reader of the JDK: imageio-ext removes it from the registry
     * when its own registers.
     */
    private static ImageReaderSpi providerOfAnotherPlugin() {
        return ImageIO.getImageReadersByFormatName("png").next().getOriginatingProvider();
    }
}
