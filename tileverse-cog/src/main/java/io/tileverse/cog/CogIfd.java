/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

/**
 * One verified Image File Directory (IFD) of a Cloud Optimized GeoTIFF: the tiling geometry needed to address its
 * tiles, and the {@link IfdTable} for any other tag.
 *
 * @param index this IFD's position among {@link CogLayout#allIfds()}, in physical (on-disk) order
 * @param width the full image width in pixels ({@code ImageWidth})
 * @param height the full image height in pixels ({@code ImageLength})
 * @param tileWidth the tile width in pixels ({@code TileWidth})
 * @param tileHeight the tile height in pixels ({@code TileLength})
 * @param samplesPerPixel the number of samples (bands) per pixel ({@code SamplesPerPixel}, default 1)
 * @param planarConfiguration how samples are interleaved ({@code PlanarConfiguration}, default 1: chunky)
 * @param newSubfileType the subfile type bit field ({@code NewSubfileType}, default 0); see {@link #isMask()}
 * @param table the underlying IFD table, for looking up any tag beyond the ones captured here
 * @param tileOffsets the {@code TileOffsets} array
 * @param tileByteCounts the {@code TileByteCounts} array
 */
record CogIfd(
        int index,
        long width,
        long height,
        long tileWidth,
        long tileHeight,
        int samplesPerPixel,
        int planarConfiguration,
        long newSubfileType,
        IfdTable table,
        ArrayRef tileOffsets,
        ArrayRef tileByteCounts) {

    private static final long TRANSPARENCY_MASK_BIT = 0x4;

    /**
     * Whether this IFD is a transparency mask ({@code NewSubfileType} bit 2) rather than an image level.
     *
     * @return true if this is a mask IFD
     */
    public boolean isMask() {
        return (newSubfileType & TRANSPARENCY_MASK_BIT) != 0;
    }

    /**
     * This IFD with its table replaced, as the directory walk does once it loads the tag values.
     *
     * @param loaded the table with the values loaded
     * @return the IFD over {@code loaded}
     */
    public CogIfd withTable(IfdTable loaded) {
        return new CogIfd(
                index,
                width,
                height,
                tileWidth,
                tileHeight,
                samplesPerPixel,
                planarConfiguration,
                newSubfileType,
                loaded,
                tileOffsets,
                tileByteCounts);
    }

    /**
     * A {@code TileOffsets} or {@code TileByteCounts} array: its decoded values when they fit inline in the IFD entry,
     * otherwise its file position.
     *
     * @param type the field type, see the {@code TYPE_*} constants in {@link TiffTag}
     * @param count the number of elements
     * @param position the file offset of the array, or -1 if it is inline
     * @param inline the decoded values, or null if the array is out-of-line
     */
    @SuppressWarnings("java:S6218") // never compared or used as a key
    public record ArrayRef(int type, long count, long position, long[] inline) {}
}
