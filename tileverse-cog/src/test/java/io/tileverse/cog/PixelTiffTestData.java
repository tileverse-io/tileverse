/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.zip.Deflater;

/**
 * Builds tiled TIFF byte arrays whose samples vary from pixel to pixel, laid out like a Cloud Optimized GeoTIFF:
 * header, IFD, out-of-line values, then tile data.
 *
 * <p>The GDAL fixtures are a single flat color, on which a window reading the wrong tile, or placing a tile at the
 * wrong offset, still compares equal. These files fill every pixel from {@link #sampleAt(int, int, int)} instead. They
 * also cover geometries missing from the GDAL fixtures: an image size that is not a whole number of tiles, and
 * {@code PlanarConfiguration = 2}.
 */
final class PixelTiffTestData {

    private static final int SAMPLES_PER_PIXEL = 3;
    private static final int BITS_PER_SAMPLE = 8;
    private static final int COMPRESSION_NONE = 1;
    private static final int COMPRESSION_ZLIB = 8;
    private static final int PHOTOMETRIC_RGB = 2;
    private static final int PLANAR_CHUNKY = 1;
    private static final int PLANAR_SEPARATE = 2;
    private static final int CLASSIC_HEADER_LENGTH = 8;

    private final int width;
    private final int height;
    private int tileWidth = 128;
    private int tileHeight = 128;
    private int planarConfiguration = PLANAR_CHUNKY;
    private int compression = COMPRESSION_NONE;
    private ByteOrder byteOrder = ByteOrder.LITTLE_ENDIAN;
    private final List<RawEntry> extraEntries = new ArrayList<>();
    private final Set<Integer> tilesWithoutData = new HashSet<>();

    private PixelTiffTestData(int width, int height) {
        this.width = width;
        this.height = height;
    }

    /**
     * Starts a builder for an image of the given pixel size.
     *
     * @param width the image width in pixels
     * @param height the image height in pixels
     * @return a new builder
     */
    static PixelTiffTestData image(int width, int height) {
        return new PixelTiffTestData(width, height);
    }

    PixelTiffTestData tiles(int tileWidth, int tileHeight) {
        this.tileWidth = tileWidth;
        this.tileHeight = tileHeight;
        return this;
    }

    PixelTiffTestData byteOrder(ByteOrder byteOrder) {
        this.byteOrder = byteOrder;
        return this;
    }

    /** Writes each band into its own plane ({@code PlanarConfiguration = 2}) rather than interleaving them. */
    PixelTiffTestData separatePlanes() {
        this.planarConfiguration = PLANAR_SEPARATE;
        return this;
    }

    /** Compresses every tile with zlib, the way GDAL's DEFLATE creation option does. */
    PixelTiffTestData deflate() {
        this.compression = COMPRESSION_ZLIB;
        return this;
    }

    /**
     * Declares one tile as holding no data, as GDAL's {@code SPARSE_OK} does: a zero offset and byte count, reading as
     * zeros.
     *
     * @param tileIndex the index into the tile grid, row-major within each plane
     * @return this builder
     */
    PixelTiffTestData sparseTile(int tileIndex) {
        tilesWithoutData.add(tileIndex);
        return this;
    }

    /**
     * Adds one more IFD entry, encoded verbatim.
     *
     * @param tag the field tag
     * @param type the field type
     * @param value the field's encoded bytes; its length must be a whole number of {@code type}-sized elements
     * @return this builder
     */
    PixelTiffTestData extraEntry(int tag, int type, byte[] value) {
        long count = value.length / TiffTag.typeSize(type);
        extraEntries.add(new RawEntry(tag, type, count, value));
        return this;
    }

    /**
     * The sample written at the given pixel and band. The coefficients are arbitrary, chosen to make neighbouring
     * pixels, rows and bands differ. The modulus is prime and shares no factor with a tile size. With 256, a tile and
     * its diagonal neighbour would hold the same samples, and a decoder swapping them would go unnoticed.
     *
     * @param x the pixel column
     * @param y the pixel row
     * @param band the band index
     * @return the sample value, in 0..250
     */
    static int sampleAt(int x, int y, int band) {
        return (x * 3 + y * 5 + band * 71) % 251;
    }

    /**
     * Lays out and encodes the file described so far.
     *
     * @return the encoded TIFF bytes
     */
    byte[] build() {
        Geometry geometry = new Geometry();
        byte[][] tilePayloads = encodeTilePayloads(geometry);
        List<RawEntry> entries = planEntries(geometry);
        Layout layout = measure(entries, tilePayloads);

        encodeTileIndexArrays(entries, tilePayloads, layout);

        ByteBuffer buffer = ByteBuffer.allocate(layout.totalLength()).order(byteOrder);
        writeHeader(buffer);
        writeEntryTable(buffer, entries, layout);
        writeOutOfLineValues(buffer, entries, layout);
        writeTilePayloads(buffer, tilePayloads, layout);
        return buffer.array();
    }

    /** The tile grid and per-tile byte count implied by the image size, tile size, and planar configuration. */
    private final class Geometry {

        private final int tilesAcross = ceilDiv(width, tileWidth);
        private final int tilesDown = ceilDiv(height, tileHeight);
        private final int planes = planarConfiguration == PLANAR_SEPARATE ? SAMPLES_PER_PIXEL : 1;
        private final int samplesPerTilePixel = planarConfiguration == PLANAR_SEPARATE ? 1 : SAMPLES_PER_PIXEL;

        int tileCount() {
            return tilesAcross * tilesDown * planes;
        }

        int tileByteCount() {
            return tileWidth * tileHeight * samplesPerTilePixel;
        }
    }

    /** Where each out-of-line value and the tile data area land, and how long the whole file is. */
    private record Layout(long[] valueOffsets, int tileDataStart, int totalLength) {}

    private record RawEntry(int tag, int type, long count, byte[] value) {}

    private List<RawEntry> planEntries(Geometry geometry) {
        List<RawEntry> entries = new ArrayList<>();
        entries.add(longEntry(TiffTag.IMAGE_WIDTH, width));
        entries.add(longEntry(TiffTag.IMAGE_LENGTH, height));
        entries.add(shortEntry(TiffTag.BITS_PER_SAMPLE, BITS_PER_SAMPLE, BITS_PER_SAMPLE, BITS_PER_SAMPLE));
        entries.add(shortEntry(TiffTag.COMPRESSION, compression));
        entries.add(shortEntry(TiffTag.PHOTOMETRIC, PHOTOMETRIC_RGB));
        entries.add(shortEntry(TiffTag.SAMPLES_PER_PIXEL, SAMPLES_PER_PIXEL));
        entries.add(shortEntry(TiffTag.PLANAR_CONFIGURATION, planarConfiguration));
        entries.add(longEntry(TiffTag.TILE_WIDTH, tileWidth));
        entries.add(longEntry(TiffTag.TILE_LENGTH, tileHeight));
        entries.add(emptyLongArrayEntry(TiffTag.TILE_OFFSETS, geometry.tileCount()));
        entries.add(emptyLongArrayEntry(TiffTag.TILE_BYTE_COUNTS, geometry.tileCount()));
        entries.addAll(extraEntries);
        entries.sort(Comparator.comparingInt(RawEntry::tag));
        return entries;
    }

    private RawEntry longEntry(int tag, long value) {
        ByteBuffer buffer = ByteBuffer.allocate(4).order(byteOrder);
        buffer.putInt((int) value);
        return new RawEntry(tag, TiffTag.TYPE_LONG, 1, buffer.array());
    }

    private RawEntry shortEntry(int tag, int... values) {
        ByteBuffer buffer = ByteBuffer.allocate(2 * values.length).order(byteOrder);
        for (int value : values) {
            buffer.putShort((short) value);
        }
        return new RawEntry(tag, TiffTag.TYPE_SHORT, values.length, buffer.array());
    }

    private static RawEntry emptyLongArrayEntry(int tag, int count) {
        return new RawEntry(tag, TiffTag.TYPE_LONG, count, new byte[4 * count]);
    }

    private Layout measure(List<RawEntry> entries, byte[][] tilePayloads) {
        int entryTableLength = 2 + 12 * entries.size() + 4;
        long cursor = alignToWord(CLASSIC_HEADER_LENGTH + entryTableLength);

        long[] valueOffsets = new long[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            byte[] value = entries.get(i).value();
            if (value.length <= 4) {
                valueOffsets[i] = -1;
            } else {
                valueOffsets[i] = cursor;
                cursor = alignToWord(cursor + value.length);
            }
        }
        int tileDataStart = Math.toIntExact(cursor);
        int tileDataLength = 0;
        for (byte[] payload : tilePayloads) {
            tileDataLength += payload.length;
        }
        return new Layout(valueOffsets, tileDataStart, tileDataStart + tileDataLength);
    }

    private void encodeTileIndexArrays(List<RawEntry> entries, byte[][] tilePayloads, Layout layout) {
        ByteBuffer offsetBuffer =
                ByteBuffer.wrap(valueOf(entries, TiffTag.TILE_OFFSETS)).order(byteOrder);
        ByteBuffer byteCountBuffer =
                ByteBuffer.wrap(valueOf(entries, TiffTag.TILE_BYTE_COUNTS)).order(byteOrder);
        int cursor = layout.tileDataStart();
        for (byte[] payload : tilePayloads) {
            offsetBuffer.putInt(payload.length == 0 ? 0 : cursor);
            byteCountBuffer.putInt(payload.length);
            cursor += payload.length;
        }
    }

    private static byte[] valueOf(List<RawEntry> entries, int tag) {
        return entries.stream()
                .filter(entry -> entry.tag() == tag)
                .findFirst()
                .orElseThrow()
                .value();
    }

    private void writeHeader(ByteBuffer buffer) {
        byte orderMark = (byte) (byteOrder == ByteOrder.LITTLE_ENDIAN ? 'I' : 'M');
        buffer.put(orderMark);
        buffer.put(orderMark);
        buffer.putShort((short) 42);
        buffer.putInt(CLASSIC_HEADER_LENGTH);
    }

    private void writeEntryTable(ByteBuffer buffer, List<RawEntry> entries, Layout layout) {
        buffer.putShort((short) entries.size());
        for (int i = 0; i < entries.size(); i++) {
            writeEntry(buffer, entries.get(i), layout.valueOffsets()[i]);
        }
        buffer.putInt(0);
    }

    private void writeEntry(ByteBuffer buffer, RawEntry entry, long valueOffset) {
        buffer.putShort((short) entry.tag());
        buffer.putShort((short) entry.type());
        buffer.putInt((int) entry.count());
        if (valueOffset < 0) {
            int slotStart = buffer.position();
            buffer.put(entry.value());
            buffer.position(slotStart + 4);
        } else {
            buffer.putInt((int) valueOffset);
        }
    }

    private void writeOutOfLineValues(ByteBuffer buffer, List<RawEntry> entries, Layout layout) {
        for (int i = 0; i < entries.size(); i++) {
            long valueOffset = layout.valueOffsets()[i];
            if (valueOffset >= 0) {
                buffer.position(Math.toIntExact(valueOffset));
                buffer.put(entries.get(i).value());
            }
        }
    }

    /**
     * Renders every tile in tile index order, planes outermost, then rows, then columns, leaving the tiles declared to
     * hold no data empty.
     */
    private byte[][] encodeTilePayloads(Geometry geometry) {
        byte[][] payloads = new byte[geometry.tileCount()][];
        int tile = 0;
        for (int plane = 0; plane < geometry.planes; plane++) {
            for (int tileY = 0; tileY < geometry.tilesDown; tileY++) {
                for (int tileX = 0; tileX < geometry.tilesAcross; tileX++) {
                    payloads[tile] = tilesWithoutData.contains(tile)
                            ? new byte[0]
                            : compress(renderTile(geometry, plane, tileX, tileY));
                    tile++;
                }
            }
        }
        return payloads;
    }

    private byte[] renderTile(Geometry geometry, int plane, int tileX, int tileY) {
        ByteBuffer tile = ByteBuffer.allocate(geometry.tileByteCount());
        for (int row = 0; row < tileHeight; row++) {
            int y = tileY * tileHeight + row;
            for (int column = 0; column < tileWidth; column++) {
                int x = tileX * tileWidth + column;
                writePixel(tile, geometry, plane, x, y);
            }
        }
        return tile.array();
    }

    private void writePixel(ByteBuffer buffer, Geometry geometry, int plane, int x, int y) {
        boolean insideImage = x < width && y < height;
        for (int sample = 0; sample < geometry.samplesPerTilePixel; sample++) {
            int band = planarConfiguration == PLANAR_SEPARATE ? plane : sample;
            buffer.put(insideImage ? (byte) sampleAt(x, y, band) : 0);
        }
    }

    private byte[] compress(byte[] tile) {
        if (compression == COMPRESSION_NONE) {
            return tile;
        }
        Deflater deflater = new Deflater();
        deflater.setInput(tile);
        deflater.finish();
        ByteArrayOutputStream deflated = new ByteArrayOutputStream();
        byte[] chunk = new byte[8192];
        while (!deflater.finished()) {
            int produced = deflater.deflate(chunk);
            deflated.write(chunk, 0, produced);
        }
        deflater.end();
        return deflated.toByteArray();
    }

    private void writeTilePayloads(ByteBuffer buffer, byte[][] tilePayloads, Layout layout) {
        buffer.position(layout.tileDataStart());
        for (byte[] payload : tilePayloads) {
            buffer.put(payload);
        }
    }

    private static long alignToWord(long offset) {
        return offset + (offset & 1);
    }

    private static int ceilDiv(int numerator, int denominator) {
        return (numerator + denominator - 1) / denominator;
    }
}
