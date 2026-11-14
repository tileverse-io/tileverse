/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * GDAL-generated COG fixtures, committed under {@code fixtures/} and copied to disk on first use: the tests open them
 * by path, and a resource inside a jar has none.
 *
 * <p>{@code src/test/resources/fixtures/generate-fixtures.sh} regenerates them and documents how each is made.
 */
public final class Fixtures {

    /** An uncompressed COG, derived from a smaller source than the other fixtures to stay well under 1 MB. */
    public static final String COG_NONE = "cog_none.tif";

    /** A COG compressed with DEFLATE, used by most layout tests. */
    public static final String COG_DEFLATE = "cog_deflate.tif";

    /** A COG compressed with LZW. */
    public static final String COG_LZW = "cog_lzw.tif";

    /** A COG compressed with JPEG. */
    public static final String COG_JPEG = "cog_jpeg.tif";

    /** A COG compressed with ZSTD. */
    public static final String COG_ZSTD = "cog_zstd.tif";

    /** A COG written in the BigTIFF format. */
    public static final String COG_BIGTIFF = "cog_bigtiff.tif";

    /** A COG with a declared nodata value, otherwise identical to {@link #COG_DEFLATE}. */
    public static final String COG_NODATA = "cog_nodata.tif";

    /** A COG declaring a distinct scale and offset per band, for pixel rescaling. */
    public static final String COG_SCALED = "cog_scaled.tif";

    /**
     * A COG with a per-dataset transparency mask, opaque over the full-resolution pixels from column 300 and row 200 up
     * to column 800 and row 700, with a matching mask for each overview.
     */
    public static final String COG_MASKED = "cog_masked.tif";

    /**
     * A COG written with GDAL's {@code SPARSE_OK=TRUE} and a nodata value of 0. Its top-left quarter is nodata and
     * holds no tile data: the first tile of the full resolution and of the first overview have offset and byte count 0.
     */
    public static final String COG_SPARSE = "cog_sparse.tif";

    /**
     * A one-band COG written with GDAL's {@code SPARSE_OK=TRUE} and a nodata value of 255. The top-left of its four
     * tiles is nodata and has no tile data. With this nodata value, a tile filled with nodata differs from a tile of
     * zeros.
     */
    public static final String COG_SPARSE_NODATA = "cog_sparse_nodata.tif";

    /** A one-band COG of 16-bit samples, Deflate with the horizontal predictor, 2 x 2 tiles of varying values. */
    public static final String COG_UINT16 = "cog_uint16.tif";

    /** A one-band COG of 32-bit float samples, Deflate with the floating point predictor, 2 x 2 tiles. */
    public static final String COG_FLOAT32 = "cog_float32.tif";

    /** A one-band COG of palette indices with a color table, 2 x 2 tiles. */
    public static final String COG_PALETTE = "cog_palette.tif";

    /** A 3-band COG with each band in a plane of its own (PlanarConfiguration 2), 2 x 2 tiles. */
    public static final String COG_PLANAR = "cog_planar.tif";

    /** A stripped (non-tiled) TIFF: not a valid COG. */
    public static final String REJECT_STRIPPED = "reject_stripped.tif";

    /** A tiled TIFF whose overview IFD was appended after the tile data by {@code gdaladdo}: not a valid COG. */
    public static final String REJECT_APPENDED_OVERVIEWS = "reject_appended_overviews.tif";

    private static final String RESOURCE_ROOT = "/fixtures/";

    private static final Map<String, Path> COPIED_FIXTURES = new ConcurrentHashMap<>();

    private Fixtures() {}

    /**
     * The on-disk path to a fixture, copied from the classpath to a temporary file on its first request in this JVM.
     *
     * @param name one of this class's fixture name constants
     * @return the fixture's on-disk path
     */
    public static Path path(String name) {
        return COPIED_FIXTURES.computeIfAbsent(name, Fixtures::copyToTempFile);
    }

    private static Path copyToTempFile(String name) {
        try (InputStream resource = openResource(name)) {
            Path tempFile = Files.createTempFile("cog-fixture-", "-" + name);
            tempFile.toFile().deleteOnExit();
            Files.copy(resource, tempFile, StandardCopyOption.REPLACE_EXISTING);
            return tempFile;
        } catch (IOException e) {
            throw new UncheckedIOException("failed to copy fixture " + name + " to a temp file", e);
        }
    }

    private static InputStream openResource(String name) {
        InputStream resource = Fixtures.class.getResourceAsStream(RESOURCE_ROOT + name);
        if (resource == null) {
            throw new IllegalArgumentException("no such fixture on the classpath: " + RESOURCE_ROOT + name);
        }
        return resource;
    }
}
