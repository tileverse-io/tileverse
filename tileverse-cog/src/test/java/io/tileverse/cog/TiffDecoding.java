/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.storage.RangeReader;
import it.geosolutions.imageio.plugins.tiff.TIFFField;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageMetadata;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageReader;
import it.geosolutions.imageioimpl.plugins.tiff.TIFFImageReaderSpi;
import java.awt.image.BufferedImage;
import java.awt.image.Raster;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.util.OptionalInt;
import javax.imageio.metadata.IIOMetadata;
import javax.imageio.stream.ImageInputStream;
import javax.imageio.stream.MemoryCacheImageInputStream;

/**
 * Opens test files as the production code does and decodes them with the imageio-ext {@link TIFFImageReader}, a TIFF
 * decoder able to read BigTIFF.
 *
 * <p>Window and reference decodes share that decoder, leaving one question under test: whether a synthetic prefix and a
 * prefixed stream present the same image as the original file.
 */
final class TiffDecoding {

    /** The key directory starts with four shorts: its version, two revisions and the number of keys. */
    private static final int GEO_KEY_HEADER_SHORTS = 4;

    /** A key takes four shorts: its id, the tag holding its value, the count of its value, and the value or its index. */
    private static final int GEO_KEY_ENTRY_SHORTS = 4;

    private TiffDecoding() {}

    /** A test file opened as the production code opens it, along with the counter recording its raw file reads. */
    record Opened(CogLayout layout, TileIndex index, RangeReader stack, CountingRangeReader counting) {

        CogIfd fullResolutionIfd() {
            return layout.ifds().get(0);
        }
    }

    static Opened open(byte[] bytes) {
        CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(bytes));
        CogLayout layout = CogLayout.open(new HeaderBlocks(counting));
        TileIndex index = new TileIndex(counting, layout.header(), CogCaches.tileIndexOf(SourceIdentity.of(counting)));
        return new Opened(layout, index, counting, counting);
    }

    static Opened openFixture(String fixtureName) throws IOException {
        return open(fixtureBytes(fixtureName));
    }

    static byte[] fixtureBytes(String fixtureName) throws IOException {
        return Files.readAllBytes(Fixtures.path(fixtureName));
    }

    static BufferedImage decodeWindow(SyntheticTiff synthetic, RangeReader stack) throws IOException {
        TIFFImageReader reader = newReader();
        try (ImageInputStream input = new PrefixedImageInputStream(synthetic.prefix(), stack, synthetic.tileRanges())) {
            reader.setInput(input);
            return reader.read(0);
        } finally {
            reader.dispose();
        }
    }

    static IIOMetadata readMetadata(SyntheticTiff view, RangeReader stack) throws IOException {
        TIFFImageReader reader = newReader();
        try (ImageInputStream input = new PrefixedImageInputStream(view.prefix(), stack)) {
            reader.setInput(input);
            return reader.getImageMetadata(0);
        } finally {
            reader.dispose();
        }
    }

    /** The field of a TIFF tag in the metadata read by the imageio-ext reader, or null. */
    static TIFFField tiffField(IIOMetadata metadata, int tag) {
        TIFFImageMetadata tiffMetadata = (TIFFImageMetadata) metadata;
        return tiffMetadata.getTIFFField(tag);
    }

    /** The value of a GeoTIFF key stored in the key directory itself, or empty. */
    static OptionalInt geoKey(IIOMetadata metadata, int keyId) {
        TIFFField directory = tiffField(metadata, TiffTag.GEO_KEY_DIRECTORY);
        if (directory == null) {
            return OptionalInt.empty();
        }
        int keyCount = directory.getAsInt(GEO_KEY_HEADER_SHORTS - 1);
        for (int key = 0; key < keyCount; key++) {
            int entry = GEO_KEY_HEADER_SHORTS + key * GEO_KEY_ENTRY_SHORTS;
            int id = directory.getAsInt(entry);
            boolean valueIsInTheDirectory = directory.getAsInt(entry + 1) == 0;
            if (id == keyId && valueIsInTheDirectory) {
                return OptionalInt.of(directory.getAsInt(entry + 3));
            }
        }
        return OptionalInt.empty();
    }

    static int readWidth(SyntheticTiff view, RangeReader stack) throws IOException {
        TIFFImageReader reader = newReader();
        try (ImageInputStream input = new PrefixedImageInputStream(view.prefix(), stack)) {
            reader.setInput(input);
            return reader.getWidth(0);
        } finally {
            reader.dispose();
        }
    }

    static BufferedImage referenceDecode(byte[] bytes) throws IOException {
        TIFFImageReader reader = newReader();
        try (ImageInputStream input = new MemoryCacheImageInputStream(new ByteArrayInputStream(bytes))) {
            reader.setInput(input);
            return reader.read(0);
        } finally {
            reader.dispose();
        }
    }

    /** The raster of a whole image of the file, decoded by the imageio-ext reader from the file itself. */
    static Raster referenceRaster(byte[] bytes, int imageIndex) throws IOException {
        TIFFImageReader reader = newReader();
        try (ImageInputStream input = new MemoryCacheImageInputStream(new ByteArrayInputStream(bytes))) {
            reader.setInput(input);
            BufferedImage image = reader.read(imageIndex);
            return image.getRaster();
        } finally {
            reader.dispose();
        }
    }

    private static TIFFImageReader newReader() throws IOException {
        return (TIFFImageReader) new TIFFImageReaderSpi().createReaderInstance();
    }
}
