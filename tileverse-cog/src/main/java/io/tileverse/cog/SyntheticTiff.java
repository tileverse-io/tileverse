/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static java.util.Objects.requireNonNull;

import io.tileverse.io.ByteRange;
import java.awt.Rectangle;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A small BigTIFF header and directory describing part of a Cloud Optimized GeoTIFF as a file of its own, for a stock
 * TIFF decoder to read without parsing the real directory.
 *
 * <p>The point is the tile index. A large COG declares {@code TileOffsets} and {@code TileByteCounts} with one element
 * per tile, and a decoder handed the real file parses both in full: hundreds of kilobytes of index to decode a few
 * tiles. The synthetic directory declares only the tiles of the view.
 *
 * <p>The {@link #prefix()} bytes followed by the real file form a valid TIFF, the view presented by
 * {@link PrefixedImageInputStream}. Every tile offset in the directory is shifted by {@link #prefixLength()}.
 *
 * <p>{@link #window(CogLayout, TileWindow, TileLocations)} builds the decode view of a window, and
 * {@link #metadataView} the georeferencing view of a whole IFD. Both copy the source tags verbatim, in the source byte
 * order, from the values loaded into the layout, except the layout tags, the offset-valued tags, and the values too
 * large for the layout to keep.
 */
final class SyntheticTiff {

    private static final Logger LOGGER = LoggerFactory.getLogger(SyntheticTiff.class);

    private static final int COMPRESSION_NONE = 1;
    private static final int COMPRESSION_ZLIB = 8;
    private static final int COMPRESSION_PACKBITS = 32773;
    private static final int COMPRESSION_DEFLATE = 32946;
    private static final int COMPRESSION_ZSTD = 50000;

    /** The layout tags, written from the view instead of copied from the source. */
    private static final Set<Integer> STRUCTURAL_TAGS = Set.of(
            TiffTag.IMAGE_WIDTH,
            TiffTag.IMAGE_LENGTH,
            TiffTag.STRIP_OFFSETS,
            TiffTag.ROWS_PER_STRIP,
            TiffTag.STRIP_BYTE_COUNTS,
            TiffTag.TILE_WIDTH,
            TiffTag.TILE_LENGTH,
            TiffTag.TILE_OFFSETS,
            TiffTag.TILE_BYTE_COUNTS);

    /**
     * Tags whose value is a file offset, meaningless in the synthetic file. imageio-ext follows {@code ExifIFD} and
     * {@code GPSInfoIFD} by default and parses whatever it lands on as a directory. Shifting the offsets is no fix: a
     * classic TIFF sub-directory would be parsed with BigTIFF field sizes. None of them matters for decoding or
     * georeferencing.
     */
    private static final Set<Integer> OFFSET_VALUED_TAGS =
            Set.of(TiffTag.SUB_IFDS, TiffTag.EXIF_IFD, TiffTag.GPS_INFO_IFD);

    /**
     * The codecs decoding a tile with no data as zeros, its intended meaning. Confirmed against the decompressors used
     * by imageio-ext: deflate and ZSTD produce nothing from empty input, and PackBits stops before its first byte.
     */
    private static final Set<Integer> CODECS_READING_A_DATA_LESS_TILE_AS_ZEROS =
            Set.of(COMPRESSION_ZLIB, COMPRESSION_DEFLATE, COMPRESSION_PACKBITS, COMPRESSION_ZSTD);

    private static final int BIGTIFF_HEADER_LENGTH = 16;
    private static final int BIGTIFF_MAGIC = 43;
    private static final int BIGTIFF_OFFSET_SIZE = 8;
    private static final int ENTRY_RECORD_LENGTH = 20;
    private static final int VALUE_SLOT_LENGTH = 8;
    private static final int ENTRY_COUNT_LENGTH = 8;
    private static final int NEXT_IFD_POINTER_LENGTH = 8;

    private final byte[] prefix;
    private final Rectangle sourceBounds;
    private final List<ByteRange> tileRanges;

    private SyntheticTiff(byte[] prefix, Rectangle sourceBounds, List<ByteRange> tileRanges) {
        this.prefix = prefix;
        this.sourceBounds = sourceBounds;
        this.tileRanges = tileRanges;
    }

    /**
     * Builds the decode view of a window: an image covering the window's tile block, tiled like the source, whose tiles
     * are the source file's tiles.
     *
     * <p>The view covers whole tiles because a TIFF tile grid starts at the image origin: a view starting mid-tile
     * would misplace the pixels. {@link #sourceBounds()} tells which source pixels the view covers, for the caller to
     * crop the window out of it.
     *
     * @param layout the verified layout of the source file
     * @param window the window to decode, computed against the IFD to read
     * @param tiles where the window's tiles lie in the source file, as located by {@link TileIndex#locate}
     * @return the decode view
     * @throws IllegalArgumentException if the window covers no tile, or holds a tile with no data under a codec unable
     *     to decode one
     */
    public static SyntheticTiff window(CogLayout layout, TileWindow window, TileLocations tiles) {
        requireNonNull(layout, "layout cannot be null");
        requireNonNull(window, "window cannot be null");
        requireNonNull(tiles, "tiles cannot be null");

        if (tiles.count() == 0) {
            throw new IllegalArgumentException("window " + window.pixelBounds() + " covers no tile of the image");
        }
        requireDataLessTilesAreDecodable(window, tiles, layout.header().byteOrder());
        return build(layout.header(), window.ifd(), tileAlignedBounds(window), tiles, false);
    }

    /**
     * Builds the georeferencing view of an IFD: its full dimensions and copyable tags, with a one-tile placeholder
     * index.
     *
     * <p>Meant for parsing the coordinate reference system and grid geometry without copying an index of possibly
     * hundreds of thousands of elements. Decoding pixels from it is not supported.
     *
     * @param layout the verified layout of the source file
     * @param ifd the IFD to describe
     * @return the georeferencing view
     */
    public static SyntheticTiff metadataView(CogLayout layout, CogIfd ifd) {
        requireNonNull(layout, "layout cannot be null");
        requireNonNull(ifd, "ifd cannot be null");

        Rectangle bounds = new Rectangle(0, 0, Math.toIntExact(ifd.width()), Math.toIntExact(ifd.height()));
        return build(layout.header(), ifd, bounds, placeholderTile(), true);
    }

    /** One tile at offset zero with no data, standing for the index of a view decoding no pixels. */
    private static TileLocations placeholderTile() {
        return new TileLocations(new long[1], new long[1]);
    }

    /**
     * The synthetic header and directory, to present to a decoder ahead of the real file. Not copied: callers only read
     * it.
     *
     * @return the prefix bytes
     */
    @SuppressWarnings("java:S2384") // the prefix is read once per decode; copying it would double a multi-KB array
    public byte[] prefix() {
        return prefix;
    }

    /**
     * The prefix length, which is also the shift applied to every source offset in the directory.
     *
     * @return the prefix length in bytes
     */
    public long prefixLength() {
        return prefix.length;
    }

    /**
     * The source pixels covered by the view: the tile block for a decode view, the whole image for a georeferencing
     * view.
     *
     * @return the covered source pixel rectangle
     */
    public Rectangle sourceBounds() {
        return new Rectangle(sourceBounds);
    }

    /**
     * The source byte ranges of the view's tiles in directory order, without sparse tiles. Empty for a georeferencing
     * view.
     *
     * @return the tile byte ranges
     */
    public List<ByteRange> tileRanges() {
        return tileRanges;
    }

    private static SyntheticTiff build(
            TiffHeader header, CogIfd ifd, Rectangle bounds, TileLocations tiles, boolean copyNewSubfileType) {
        List<PlannedEntry> entries = planEntries(header, ifd, bounds, tiles.count(), copyNewSubfileType);
        Layout layout = measure(entries);
        fillTileIndexArrays(entries, tiles, layout.prefixLength(), header.byteOrder());
        byte[] prefix = encode(entries, layout, header.byteOrder());
        return new SyntheticTiff(prefix, bounds, tiles.ranges());
    }

    /** The pixels of the window's tile block, clipped to the image: the last tile row and column may be short. */
    private static Rectangle tileAlignedBounds(TileWindow window) {
        CogIfd ifd = window.ifd();
        long startX = window.minTileX() * ifd.tileWidth();
        long startY = window.minTileY() * ifd.tileHeight();
        long endX = Math.min((window.maxTileX() + 1L) * ifd.tileWidth(), ifd.width());
        long endY = Math.min((window.maxTileY() + 1L) * ifd.tileHeight(), ifd.height());
        return new Rectangle(
                Math.toIntExact(startX),
                Math.toIntExact(startY),
                Math.toIntExact(endX - startX),
                Math.toIntExact(endY - startY));
    }

    /**
     * Rejects a window holding a tile with no data when the source codec cannot decode one.
     *
     * <p>A zero byte count means the tile reads as zeros, and only some decompressors honor it. An uncompressed tile
     * reads a whole tile from its offset. The offset lands in the prefix, and the directory decodes as pixels. A JPEG
     * tile subtracts two from the byte count before reading. An LZW tile reads the first two bytes of an empty array.
     */
    private static void requireDataLessTilesAreDecodable(TileWindow window, TileLocations tiles, ByteOrder order) {
        int compression = compressionOf(window.ifd(), order);
        if (CODECS_READING_A_DATA_LESS_TILE_AS_ZEROS.contains(compression)) {
            return;
        }
        List<Long> tileIndices = window.tileIndices();
        for (int tile = 0; tile < tiles.count(); tile++) {
            if (tiles.byteCounts()[tile] == 0) {
                throw new IllegalArgumentException("tile " + tileIndices.get(tile)
                        + " of the requested window declares no data, which compression " + compression
                        + " cannot decode as the zeros such a tile is meant to read as");
            }
        }
    }

    private static int compressionOf(CogIfd ifd, ByteOrder order) {
        return ifd.table()
                .entry(TiffTag.COMPRESSION)
                .map(entry -> (int) entry.asLong(0, order))
                .orElse(COMPRESSION_NONE);
    }

    private static List<PlannedEntry> planEntries(
            TiffHeader header, CogIfd ifd, Rectangle bounds, int tileCount, boolean copyNewSubfileType) {
        List<PlannedEntry> entries = new ArrayList<>(copiedEntries(ifd, copyNewSubfileType));
        ByteOrder order = header.byteOrder();
        entries.add(PlannedEntry.longValue(TiffTag.IMAGE_WIDTH, bounds.width, order));
        entries.add(PlannedEntry.longValue(TiffTag.IMAGE_LENGTH, bounds.height, order));
        entries.add(PlannedEntry.longValue(TiffTag.TILE_WIDTH, ifd.tileWidth(), order));
        entries.add(PlannedEntry.longValue(TiffTag.TILE_LENGTH, ifd.tileHeight(), order));
        entries.add(PlannedEntry.long8Array(TiffTag.TILE_OFFSETS, tileCount));
        entries.add(PlannedEntry.long8Array(TiffTag.TILE_BYTE_COUNTS, tileCount));
        entries.sort(Comparator.comparingInt(PlannedEntry::tag));
        return entries;
    }

    /** The source entries copied into the view, with their loaded values. */
    private static List<PlannedEntry> copiedEntries(CogIfd ifd, boolean copyNewSubfileType) {
        List<PlannedEntry> copied = new ArrayList<>();
        for (IfdEntry entry : ifd.table().entries()) {
            if (isCopyable(entry, copyNewSubfileType)) {
                copied.add(new PlannedEntry(entry.tag(), entry.type(), entry.count(), entry.value()));
            }
        }
        return copied;
    }

    /**
     * Whether an entry is copied: not a layout tag, not an offset-valued tag, and loaded. The layout leaves a value too
     * large to keep in the file. Such a value would dominate the prefix, and no tag needed to decode or georeference
     * pixels comes near that size.
     */
    private static boolean isCopyable(IfdEntry entry, boolean copyNewSubfileType) {
        if (STRUCTURAL_TAGS.contains(entry.tag()) || OFFSET_VALUED_TAGS.contains(entry.tag())) {
            return false;
        }
        if (entry.tag() == TiffTag.NEW_SUBFILE_TYPE && !copyNewSubfileType) {
            return false;
        }
        if (!entry.hasValue()) {
            LOGGER.debug(
                    "skipping tag {}: its {} byte value is too large to keep in memory",
                    entry.tag(),
                    entry.valueByteLength());
            return false;
        }
        return true;
    }

    private static Layout measure(List<PlannedEntry> entries) {
        int tableLength = ENTRY_COUNT_LENGTH + ENTRY_RECORD_LENGTH * entries.size() + NEXT_IFD_POINTER_LENGTH;
        long cursor = alignToValueSlot((long) BIGTIFF_HEADER_LENGTH + tableLength);

        long[] valueOffsets = new long[entries.size()];
        for (int i = 0; i < entries.size(); i++) {
            byte[] value = entries.get(i).value();
            if (value.length <= VALUE_SLOT_LENGTH) {
                valueOffsets[i] = -1;
            } else {
                valueOffsets[i] = cursor;
                cursor = alignToValueSlot(cursor + value.length);
            }
        }
        return new Layout(valueOffsets, Math.toIntExact(cursor));
    }

    /**
     * Fills the tile index arrays once the prefix length is known, shifting every offset by it.
     *
     * <p>A tile with no data keeps offset zero. Nothing is read for it: only codecs decoding an empty tile as zeros get
     * this far.
     */
    private static void fillTileIndexArrays(
            List<PlannedEntry> entries, TileLocations tiles, long prefixLength, ByteOrder order) {
        ByteBuffer offsets =
                ByteBuffer.wrap(valueOf(entries, TiffTag.TILE_OFFSETS)).order(order);
        ByteBuffer byteCounts =
                ByteBuffer.wrap(valueOf(entries, TiffTag.TILE_BYTE_COUNTS)).order(order);
        for (int tile = 0; tile < tiles.count(); tile++) {
            long byteCount = tiles.byteCounts()[tile];
            offsets.putLong(byteCount == 0 ? 0 : tiles.offsets()[tile] + prefixLength);
            byteCounts.putLong(byteCount);
        }
    }

    private static byte[] valueOf(List<PlannedEntry> entries, int tag) {
        return entries.stream()
                .filter(entry -> entry.tag() == tag)
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("the writer did not plan tag " + tag))
                .value();
    }

    private static byte[] encode(List<PlannedEntry> entries, Layout layout, ByteOrder order) {
        ByteBuffer buffer = ByteBuffer.allocate(layout.prefixLength()).order(order);
        writeHeader(buffer, order);
        writeEntryTable(buffer, entries, layout);
        writeOutOfLineValues(buffer, entries, layout);
        return buffer.array();
    }

    private static void writeHeader(ByteBuffer buffer, ByteOrder order) {
        byte orderMark = (byte) (order == ByteOrder.LITTLE_ENDIAN ? 'I' : 'M');
        buffer.put(orderMark);
        buffer.put(orderMark);
        buffer.putShort((short) BIGTIFF_MAGIC);
        buffer.putShort((short) BIGTIFF_OFFSET_SIZE);
        buffer.putShort((short) 0);
        buffer.putLong(BIGTIFF_HEADER_LENGTH);
    }

    private static void writeEntryTable(ByteBuffer buffer, List<PlannedEntry> entries, Layout layout) {
        buffer.putLong(entries.size());
        for (int i = 0; i < entries.size(); i++) {
            writeEntry(buffer, entries.get(i), layout.valueOffsets()[i]);
        }
        buffer.putLong(0);
    }

    private static void writeEntry(ByteBuffer buffer, PlannedEntry entry, long valueOffset) {
        buffer.putShort((short) entry.tag());
        buffer.putShort((short) entry.type());
        buffer.putLong(entry.count());
        if (valueOffset < 0) {
            int slotStart = buffer.position();
            buffer.put(entry.value());
            buffer.position(slotStart + VALUE_SLOT_LENGTH);
        } else {
            buffer.putLong(valueOffset);
        }
    }

    private static void writeOutOfLineValues(ByteBuffer buffer, List<PlannedEntry> entries, Layout layout) {
        for (int i = 0; i < entries.size(); i++) {
            long valueOffset = layout.valueOffsets()[i];
            if (valueOffset >= 0) {
                buffer.position(Math.toIntExact(valueOffset));
                buffer.put(entries.get(i).value());
            }
        }
    }

    private static long alignToValueSlot(long offset) {
        long remainder = offset % VALUE_SLOT_LENGTH;
        return remainder == 0 ? offset : offset + VALUE_SLOT_LENGTH - remainder;
    }

    /** One directory entry to write, with its value already encoded. */
    @SuppressWarnings("java:S6218") // never compared or used as a key
    private record PlannedEntry(int tag, int type, long count, byte[] value) {

        static PlannedEntry longValue(int tag, long value, ByteOrder order) {
            ByteBuffer encoded =
                    ByteBuffer.allocate(TiffTag.typeSize(TiffTag.TYPE_LONG)).order(order);
            encoded.putInt(Math.toIntExact(value));
            return new PlannedEntry(tag, TiffTag.TYPE_LONG, 1, encoded.array());
        }

        static PlannedEntry long8Array(int tag, int count) {
            byte[] value = new byte[count * TiffTag.typeSize(TiffTag.TYPE_LONG8)];
            return new PlannedEntry(tag, TiffTag.TYPE_LONG8, count, value);
        }
    }

    /** Where each out-of-line value goes in the prefix, and the prefix length. */
    @SuppressWarnings("java:S6218") // never compared or used as a key
    private record Layout(long[] valueOffsets, int prefixLength) {}
}
