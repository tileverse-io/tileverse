/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.cog.CogVerificationException.Reason;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * The verified layout of a Cloud Optimized GeoTIFF: its header, the optional GDAL ghost area, its Image File
 * Directories (IFDs), and the end of the header region.
 *
 * <p>{@link #open(RangeReader)} walks the IFD chain. It rejects, with a {@link CogVerificationException}, a file with
 * an IFD table or an out-of-line value placed at or after the first tile data. The walk also loads the values of the
 * tags other than the tile index arrays, up to {@value #MAX_LOADED_VALUE_BYTES} bytes each, and the layout then answers
 * for its tags without the file.
 */
final class CogLayout {

    /**
     * The longest IFD chain accepted. No real pyramid comes close, and counting iterations also stops a next-IFD
     * pointer that loops back on itself.
     */
    private static final int MAX_IFD_CHAIN_LENGTH = 64;

    /**
     * The largest tag value loaded into the layout. A bigger one stays in the file: it would dominate the memory of the
     * layout, and no tag needed to decode or georeference pixels comes near this size.
     */
    static final int MAX_LOADED_VALUE_BYTES = 1_048_576;

    /**
     * The most bytes of tag values loaded for one file. A value is left in the file when loading it would exceed this
     * total, as a value above {@link #MAX_LOADED_VALUE_BYTES} is. Without the limit, a file declaring thousands of
     * large values would make the reader allocate them all when it opens. The values are loaded from the smallest up:
     * large values do not displace the small ones needed to decode and georeference the pixels, such as the JPEG
     * tables and the GeoTIFF keys.
     */
    static final int MAX_LOADED_FILE_BYTES = 16 * MAX_LOADED_VALUE_BYTES;

    /** The {@code PlanarConfiguration} of an image storing each band in tiles of its own. */
    private static final int SEPARATE_PLANES = 2;

    /** The largest value of the {@code SamplesPerPixel} tag, a SHORT. */
    private static final int MAX_SAMPLES_PER_PIXEL = 65_535;

    private final TiffHeader header;
    private final GhostHeader ghost;
    private final long headerEnd;
    private final List<CogIfd> allIfds;
    private final List<CogIfd> ifds;

    private CogLayout(TiffHeader header, GhostHeader ghost, long headerEnd, List<CogIfd> allIfds) {
        this.header = header;
        this.ghost = ghost;
        this.headerEnd = headerEnd;
        this.allIfds = allIfds;
        this.ifds = allIfds.stream()
                .filter(ifd -> !ifd.isMask())
                .sorted(Comparator.comparingLong(CogLayout::pixelArea).reversed())
                .toList();
    }

    /**
     * The ordering key of {@link #ifds()}, which puts the full-resolution image first whatever the physical order of
     * the IFDs. The sort is stable: IFDs of equal area keep their physical order.
     */
    private static long pixelArea(CogIfd ifd) {
        return ifd.width() * ifd.height();
    }

    /**
     * Verifies that {@code reader} reads a Cloud Optimized GeoTIFF, and loads the tag values of its directories.
     *
     * <p>The walk reads the header, the ghost area and each IFD table with small reads, then the out-of-line tag values
     * in one batched read, and the first tile offsets of the out-of-line index arrays in another. Over
     * {@link HeaderBlocks}, the small reads cost one request per block holding directories, and the batched reads cost
     * nothing for the values inside those blocks. GDAL writes the header, the ghost area, the IFDs and their values in
     * the first kilobytes of the file: one request reads them all.
     *
     * @param reader the reader of the file
     * @return the verified layout
     * @throws CogVerificationException if the file is not a well-formed Cloud Optimized GeoTIFF
     */
    public static CogLayout open(RangeReader reader) {
        return verify(reader);
    }

    /**
     * The file's TIFF or BigTIFF header.
     *
     * @return the header
     */
    public TiffHeader header() {
        return header;
    }

    /**
     * The GDAL ghost area.
     *
     * @return the ghost header, with {@link GhostHeader#present()} false if the file has none
     */
    public GhostHeader ghost() {
        return ghost;
    }

    /**
     * The end of the header region: the smallest offset of a first tile holding data, across all IFDs, or the end of
     * the metadata when no first tile holds data. Every IFD table and out-of-line value lies before it.
     *
     * @return the exclusive end offset of the header region
     */
    public long headerEnd() {
        return headerEnd;
    }

    /**
     * The image IFDs, without mask subfiles, largest first: index 0 is the full-resolution image, and each next one a
     * coarser overview, whatever their physical order.
     *
     * @return the image IFDs, largest first
     */
    public List<CogIfd> ifds() {
        return ifds;
    }

    /**
     * Every IFD, masks included, in physical order.
     *
     * @return every IFD
     */
    public List<CogIfd> allIfds() {
        return allIfds;
    }

    /**
     * The transparency mask with the dimensions of {@code level}, as written by GDAL next to every level of a file with
     * a per-dataset mask.
     *
     * @param level an image level from {@link #ifds()}
     * @return the level's mask, or empty if the file has no mask of that size
     */
    public Optional<CogIfd> maskOf(CogIfd level) {
        return allIfds.stream()
                .filter(CogIfd::isMask)
                .filter(mask -> mask.width() == level.width() && mask.height() == level.height())
                .findFirst();
    }

    /**
     * The position in {@link #allIfds()} of an image level.
     *
     * @param overviewChoice the index into {@link #ifds()}, 0 being the full-resolution image
     * @return the matching index into {@link #allIfds()}
     */
    public int physicalIndex(int overviewChoice) {
        return ifds.get(overviewChoice).index();
    }

    private static CogLayout verify(RangeReader reader) {
        TiffHeader header = TiffHeader.read(reader);
        GhostHeader ghost = GhostHeader.read(reader, header);
        requireCompatibleEdition(ghost);

        Walk walk = walkIfdChain(reader, header);
        requireImageIfd(walk.ifds());
        List<CogIfd> ifds = TagValueLoader.load(reader, header, walk.ifds());
        long headerEnd = resolveHeaderEnd(reader, header, ifds, walk.metadataExtents());
        requireNoMetadataAfterHeaderEnd(walk.metadataExtents(), headerEnd);
        return new CogLayout(header, ghost, headerEnd, ifds);
    }

    private static void requireCompatibleEdition(GhostHeader ghost) {
        if (ghost.incompatibleEdition()) {
            throw new CogVerificationException(
                    Reason.INCOMPATIBLE_EDITION,
                    "the file declares KNOWN_INCOMPATIBLE_EDITION=YES: it was edited after it was written, and its"
                            + " layout cannot be relied on");
        }
    }

    private static Walk walkIfdChain(RangeReader reader, TiffHeader header) {
        List<WalkedIfd> walked = new ArrayList<>();
        List<Extent> metadataExtents = new ArrayList<>();

        long offset = header.firstIfdOffset();
        int visited = 0;
        while (offset != 0) {
            requireChainNotTooLong(visited, offset);
            requireReadableOffset(offset);
            IfdTable table = IfdTable.read(reader, header, offset);
            metadataExtents.add(tableExtent(table));
            walked.add(buildWalkedIfd(table, header, metadataExtents));
            offset = table.nextIfdOffset();
            visited++;
        }
        return new Walk(finalizeInPhysicalOrder(walked), metadataExtents);
    }

    private static void requireChainNotTooLong(int visited, long offset) {
        if (visited >= MAX_IFD_CHAIN_LENGTH) {
            throw new CogVerificationException(
                    Reason.IFD_CHAIN_TOO_LONG,
                    "IFD chain exceeds " + MAX_IFD_CHAIN_LENGTH + " entries at offset " + offset
                            + "; a well-formed pyramid never needs this many levels, and a repeated offset would"
                            + " loop forever");
        }
    }

    /** The offsets of a BigTIFF are unsigned in the file. One past the largest offset of a file reads as negative. */
    private static void requireReadableOffset(long offset) {
        if (offset < 0) {
            throw new CogVerificationException(
                    "IFD offset " + Long.toUnsignedString(offset) + " lies past the largest offset of a file");
        }
    }

    /** Requires at least one IFD that is not a transparency mask: a file of masks alone has no image to read. */
    private static void requireImageIfd(List<CogIfd> allIfds) {
        if (allIfds.isEmpty()) {
            throw new CogVerificationException(Reason.NOT_TIFF, "the file declares no Image File Directory at all");
        }
        boolean hasImageIfd = allIfds.stream().anyMatch(ifd -> !ifd.isMask());
        if (!hasImageIfd) {
            throw new CogVerificationException(
                    Reason.NO_TILE_OFFSETS,
                    "the file has no image IFD: every IFD present is a transparency mask subfile");
        }
    }

    private static Extent tableExtent(IfdTable table) {
        return new Extent(table.offset(), table.offset() + table.tableByteLength());
    }

    private static WalkedIfd buildWalkedIfd(IfdTable table, TiffHeader header, List<Extent> metadataExtents) {
        requireTiled(table);
        recordOutOfLineExtents(table, header, metadataExtents);

        ByteOrder order = header.byteOrder();
        long width = requiredSize(table, TiffTag.IMAGE_WIDTH, order);
        long height = requiredSize(table, TiffTag.IMAGE_LENGTH, order);
        long tileWidth = requiredSize(table, TiffTag.TILE_WIDTH, order);
        long tileHeight = requiredSize(table, TiffTag.TILE_LENGTH, order);
        int samplesPerPixel = samplesPerPixel(table, order);
        int planarConfiguration = (int) optionalLong(table, TiffTag.PLANAR_CONFIGURATION, order, 1);
        long newSubfileType = optionalLong(table, TiffTag.NEW_SUBFILE_TYPE, order, 0);

        CogIfd.ArrayRef tileOffsets = arrayRef(table, TiffTag.TILE_OFFSETS, header);
        CogIfd.ArrayRef tileByteCounts = arrayRef(table, TiffTag.TILE_BYTE_COUNTS, header);

        WalkedIfd walked = new WalkedIfd(
                table,
                width,
                height,
                tileWidth,
                tileHeight,
                samplesPerPixel,
                planarConfiguration,
                newSubfileType,
                tileOffsets,
                tileByteCounts);
        walked.requireAnElementPerTile();
        return walked;
    }

    /**
     * Requires {@code TileOffsets} and {@code TileWidth}: a COG depends on random tile access. A stripped file is
     * rejected with advice on re-tiling it.
     */
    private static void requireTiled(IfdTable table) {
        boolean hasTileOffsets = table.entry(TiffTag.TILE_OFFSETS).isPresent();
        boolean hasTileWidth = table.entry(TiffTag.TILE_WIDTH).isPresent();
        if (hasTileOffsets && hasTileWidth) {
            return;
        }
        if (table.entry(TiffTag.STRIP_OFFSETS).isPresent()) {
            throw new CogVerificationException(
                    Reason.STRIPPED,
                    "stripped TIFF at IFD offset " + table.offset()
                            + ": re-tile with gdal_translate -co TILED=YES, or write it with gdal_translate -of COG,"
                            + " before serving it as a Cloud Optimized GeoTIFF");
        }
        throw new CogVerificationException(
                Reason.NO_TILE_OFFSETS, "IFD at offset " + table.offset() + " has no TileOffsets/TileWidth tags");
    }

    private static void recordOutOfLineExtents(IfdTable table, TiffHeader header, List<Extent> metadataExtents) {
        for (IfdEntry entry : table.entries()) {
            if (!entry.isInline(header.bigTiff())) {
                long start = entry.valueOrOffset();
                metadataExtents.add(new Extent(start, start + entry.valueByteLength()));
            }
        }
    }

    /** The size of an image or of its tiles along one axis. A file declaring a size of zero or less is malformed. */
    private static long requiredSize(IfdTable table, int tag, ByteOrder order) {
        long size = requiredLong(table, tag, order);
        if (size <= 0) {
            throw new CogVerificationException(
                    "IFD at offset " + table.offset() + " declares the size " + size + " in tag " + tag);
        }
        return size;
    }

    /** The samples of a pixel, one when the tag is absent. The tag is a SHORT, and a pixel has one sample or more. */
    private static int samplesPerPixel(IfdTable table, ByteOrder order) {
        long samples = optionalLong(table, TiffTag.SAMPLES_PER_PIXEL, order, 1);
        if (samples < 1 || samples > MAX_SAMPLES_PER_PIXEL) {
            throw new CogVerificationException(
                    "IFD at offset " + table.offset() + " declares " + samples + " samples per pixel");
        }
        return (int) samples;
    }

    private static long requiredLong(IfdTable table, int tag, ByteOrder order) {
        IfdEntry entry = table.entry(tag)
                .orElseThrow(() -> new CogVerificationException(
                        "IFD at offset " + table.offset() + " is missing required tag " + tag));
        return singleValue(entry, order);
    }

    private static long optionalLong(IfdTable table, int tag, ByteOrder order, long defaultValue) {
        return table.entry(tag).map(entry -> singleValue(entry, order)).orElse(defaultValue);
    }

    /**
     * The value of a tag declaring one number. Such a value fits its entry, and the walk reads it before the
     * out-of-line values are loaded. A value stored out of line is not one number, and the file is malformed.
     */
    private static long singleValue(IfdEntry entry, ByteOrder order) {
        if (!entry.hasValue()) {
            throw new CogVerificationException("tag " + entry.tag() + " declares " + entry.count()
                    + " elements stored out of line, where one number is required");
        }
        return entry.asLong(0, order);
    }

    private static CogIfd.ArrayRef arrayRef(IfdTable table, int tag, TiffHeader header) {
        IfdEntry entry = table.entry(tag)
                .orElseThrow(() -> new CogVerificationException(
                        "IFD at offset " + table.offset() + " is missing required tag " + tag));
        requireIntegers(table, entry);
        if (entry.isInline(header.bigTiff())) {
            long[] inline = decodeInlineArray(entry, header.byteOrder());
            return new CogIfd.ArrayRef(entry.type(), entry.count(), -1, inline);
        }
        return new CogIfd.ArrayRef(entry.type(), entry.count(), entry.valueOrOffset(), null);
    }

    /** A tile index holds SHORT, LONG or LONG8 values: {@link TileIndex} decodes no other type. */
    private static void requireIntegers(IfdTable table, IfdEntry entry) {
        if (!entry.holdsIntegers()) {
            throw new CogVerificationException("IFD at offset " + table.offset() + " declares tag " + entry.tag()
                    + " with the field type " + entry.type() + ", where a tile index holds SHORT, LONG or LONG8");
        }
    }

    private static long[] decodeInlineArray(IfdEntry entry, ByteOrder order) {
        int count = Math.toIntExact(entry.count());
        long[] values = new long[count];
        for (int index = 0; index < count; index++) {
            values[index] = entry.asLong(index, order);
        }
        return values;
    }

    /**
     * Sorts the walked IFDs by table offset and numbers them: the order of the next-IFD pointers need not match the
     * physical order promised by {@link #allIfds()}.
     */
    private static List<CogIfd> finalizeInPhysicalOrder(List<WalkedIfd> walked) {
        List<WalkedIfd> sorted = new ArrayList<>(walked);
        sorted.sort(Comparator.comparingLong(walkedIfd -> walkedIfd.table().offset()));

        List<CogIfd> result = new ArrayList<>(sorted.size());
        for (int index = 0; index < sorted.size(); index++) {
            result.add(sorted.get(index).toCogIfd(index));
        }
        return List.copyOf(result);
    }

    /**
     * The smallest offset of a first tile holding data. A file written by GDAL with {@code SPARSE_OK} gives a tile
     * without data the offset 0, a place inside the file header: such a tile marks no end of the header. With no first
     * tile holding data, the header ends with the metadata.
     */
    private static long resolveHeaderEnd(
            RangeReader reader, TiffHeader header, List<CogIfd> ifds, List<Extent> metadataExtents) {
        long[] firstTileOffsets = firstTileOffsetsPerIfd(reader, header, ifds);
        long headerEnd = Long.MAX_VALUE;
        for (long offset : firstTileOffsets) {
            if (holdsData(offset)) {
                headerEnd = Math.min(headerEnd, offset);
            }
        }
        if (headerEnd == Long.MAX_VALUE) {
            return endOfMetadata(metadataExtents);
        }
        return headerEnd;
    }

    /**
     * Resolves the first tile offset of each IFD, probing all out-of-line arrays in one batched read: one round trip
     * per file, whatever the number of IFDs.
     */
    private static long[] firstTileOffsetsPerIfd(RangeReader reader, TiffHeader header, List<CogIfd> ifds) {
        long[] resolved = new long[ifds.size()];
        List<Integer> pendingIfdIndexes = new ArrayList<>();
        List<ByteBuffer> pendingBuffers = new ArrayList<>();
        List<RangeRequest> pendingRequests = new ArrayList<>();

        for (int index = 0; index < ifds.size(); index++) {
            CogIfd.ArrayRef tileOffsets = ifds.get(index).tileOffsets();
            if (tileOffsets.inline() != null) {
                resolved[index] = tileOffsets.inline()[0];
            } else {
                int typeSize = TiffTag.typeSize(tileOffsets.type());
                ByteBuffer buffer = ByteBuffer.allocate(typeSize);
                pendingIfdIndexes.add(index);
                pendingBuffers.add(buffer);
                pendingRequests.add(RangeRequest.of(tileOffsets.position(), typeSize, buffer));
            }
        }
        if (!pendingRequests.isEmpty()) {
            reader.readRanges(pendingRequests);
            decodePendingFirstOffsets(ifds, header, pendingIfdIndexes, pendingBuffers, resolved);
        }
        return resolved;
    }

    private static void decodePendingFirstOffsets(
            List<CogIfd> ifds,
            TiffHeader header,
            List<Integer> pendingIfdIndexes,
            List<ByteBuffer> pendingBuffers,
            long[] resolved) {
        for (int pending = 0; pending < pendingIfdIndexes.size(); pending++) {
            int ifdIndex = pendingIfdIndexes.get(pending);
            CogIfd.ArrayRef tileOffsets = ifds.get(ifdIndex).tileOffsets();
            ByteBuffer buffer = pendingBuffers.get(pending).flip();
            requireWholeElement(tileOffsets, buffer);
            buffer.order(header.byteOrder());
            resolved[ifdIndex] = TiffTag.readElement(buffer, tileOffsets.type());
        }
    }

    /** A file cut before the end of the first element of a tile offsets array is malformed. */
    private static void requireWholeElement(CogIfd.ArrayRef tileOffsets, ByteBuffer read) {
        int elementSize = TiffTag.typeSize(tileOffsets.type());
        if (read.remaining() < elementSize) {
            throw new CogVerificationException("the tile index array at offset " + tileOffsets.position()
                    + " ends past the end of the file: only " + read.remaining() + " of its first " + elementSize
                    + " bytes are readable");
        }
    }

    private static boolean holdsData(long tileOffset) {
        return tileOffset != 0;
    }

    private static long endOfMetadata(List<Extent> metadataExtents) {
        long end = 0;
        for (Extent extent : metadataExtents) {
            end = Math.max(end, extent.end());
        }
        return end;
    }

    private static void requireNoMetadataAfterHeaderEnd(List<Extent> metadataExtents, long headerEnd) {
        for (Extent extent : metadataExtents) {
            if (extent.end() > headerEnd) {
                throw new CogVerificationException(
                        Reason.METADATA_AFTER_TILE_DATA,
                        "metadata at offset " + extent.start() + " (through " + extent.end()
                                + ") is positioned at or after the first tile data offset " + headerEnd);
            }
        }
    }

    private record Walk(List<CogIfd> ifds, List<Extent> metadataExtents) {}

    private record Extent(long start, long end) {}

    private record WalkedIfd(
            IfdTable table,
            long width,
            long height,
            long tileWidth,
            long tileHeight,
            int samplesPerPixel,
            int planarConfiguration,
            long newSubfileType,
            CogIfd.ArrayRef tileOffsets,
            CogIfd.ArrayRef tileByteCounts) {

        /**
         * Requires both tile arrays to hold an element for each tile of the image. A window over a tile past the end
         * of a shorter array would find no offset or byte count for it.
         */
        void requireAnElementPerTile() {
            long tiles = tileCount();
            requireAtLeast(tiles, TiffTag.TILE_OFFSETS, tileOffsets);
            requireAtLeast(tiles, TiffTag.TILE_BYTE_COUNTS, tileByteCounts);
        }

        private long tileCount() {
            long tilesAcross = Math.floorDiv(width - 1, tileWidth) + 1;
            long tilesDown = Math.floorDiv(height - 1, tileHeight) + 1;
            long planes = planarConfiguration == SEPARATE_PLANES ? samplesPerPixel : 1;
            try {
                long tilesPerPlane = Math.multiplyExact(tilesAcross, tilesDown);
                return Math.multiplyExact(tilesPerPlane, planes);
            } catch (ArithmeticException tooMany) {
                throw new CogVerificationException("IFD at offset " + table.offset() + " declares " + width + " x "
                        + height + " pixels in tiles of " + tileWidth + " x " + tileHeight
                        + ", more tiles than a file can index");
            }
        }

        private void requireAtLeast(long tiles, int tag, CogIfd.ArrayRef array) {
            if (array.count() < tiles) {
                throw new CogVerificationException("IFD at offset " + table.offset() + " has " + tiles
                        + " tiles, but tag " + tag + " declares " + array.count() + " elements");
            }
        }

        CogIfd toCogIfd(int index) {
            return new CogIfd(
                    index,
                    width,
                    height,
                    tileWidth,
                    tileHeight,
                    samplesPerPixel,
                    planarConfiguration,
                    newSubfileType,
                    table,
                    tileOffsets,
                    tileByteCounts);
        }
    }

    /**
     * The structural metadata ("ghost") area written by GDAL's COG driver right after the file header: a few
     * {@code KEY=VALUE} hints about the layout.
     *
     * <p>Only a hint: a missing or unreadable ghost area parses as {@link #absent()}, and whether the file is a proper
     * COG is decided by verifying its TIFF structure.
     *
     * @param present whether a ghost area was found and parsed
     * @param values the decoded pairs, empty when {@code present} is false
     */
    record GhostHeader(boolean present, Map<String, String> values) {

        private static final String SIZE_MARKER = "GDAL_STRUCTURAL_METADATA_SIZE=";
        private static final int SIZE_FIELD_LENGTH = 6;
        private static final String SIZE_SUFFIX = " bytes\n";
        private static final int MARKER_LINE_LENGTH = SIZE_MARKER.length() + SIZE_FIELD_LENGTH + SIZE_SUFFIX.length();
        private static final int PROBE_LENGTH = 64;

        private static final String LAYOUT_KEY = "LAYOUT";
        private static final String IFDS_BEFORE_DATA = "IFDS_BEFORE_DATA";
        private static final String KNOWN_INCOMPATIBLE_EDITION_KEY = "KNOWN_INCOMPATIBLE_EDITION";
        private static final String YES = "YES";

        /**
         * Reads the ghost area following the file header. Never throws: anything malformed parses as {@link #absent()}.
         *
         * @param reader the range reader to read from
         * @param header the file header, for where the ghost area starts
         * @return the ghost header, or {@link #absent()}
         */
        public static GhostHeader read(RangeReader reader, TiffHeader header) {
            try {
                return parse(reader, ghostOffset(header));
            } catch (NumberFormatException | IndexOutOfBoundsException | BufferUnderflowException malformed) {
                return absent();
            }
        }

        /**
         * Whether the ghost area declares {@code LAYOUT=IFDS_BEFORE_DATA}: every IFD laid out ahead of the tile data.
         *
         * @return true if the ghost area declares that layout
         */
        public boolean ifdsBeforeData() {
            return IFDS_BEFORE_DATA.equals(values.get(LAYOUT_KEY));
        }

        /**
         * Whether the ghost area declares {@code KNOWN_INCOMPATIBLE_EDITION=YES}, marking a layout that cannot be
         * relied on.
         *
         * @return true if the ghost area sets that flag
         */
        public boolean incompatibleEdition() {
            return YES.equals(values.get(KNOWN_INCOMPATIBLE_EDITION_KEY));
        }

        /**
         * The ghost header of a file without a usable ghost area.
         *
         * @return a ghost header with {@code present} false and no values
         */
        public static GhostHeader absent() {
            return new GhostHeader(false, Map.of());
        }

        private static long ghostOffset(TiffHeader header) {
            return header.bigTiff() ? 16 : 8;
        }

        private static GhostHeader parse(RangeReader reader, long ghostOffset) {
            ByteBuffer probe = reader.readRange(ghostOffset, PROBE_LENGTH);
            probe.flip();
            String probeText = readAscii(probe, probe.remaining());
            if (!hasMarkerLine(probeText)) {
                return absent();
            }
            int contentLength = parseContentLength(probeText);
            if (contentLength < 0) {
                return absent();
            }
            Map<String, String> values = readValues(reader, ghostOffset, contentLength);
            return new GhostHeader(true, values);
        }

        /** The marker line of GDAL: the marker, a size of six characters, and {@code " bytes"}. */
        private static boolean hasMarkerLine(String probeText) {
            int suffixStart = SIZE_MARKER.length() + SIZE_FIELD_LENGTH;
            return probeText.startsWith(SIZE_MARKER) && probeText.startsWith(SIZE_SUFFIX, suffixStart);
        }

        private static int parseContentLength(String probeText) {
            String sizeField = probeText.substring(SIZE_MARKER.length(), SIZE_MARKER.length() + SIZE_FIELD_LENGTH);
            return Integer.parseInt(sizeField.trim());
        }

        private static Map<String, String> readValues(RangeReader reader, long ghostOffset, int contentLength) {
            long contentOffset = ghostOffset + MARKER_LINE_LENGTH;
            ByteBuffer contentBuffer = reader.readRange(contentOffset, contentLength);
            contentBuffer.flip();
            String content = readAscii(contentBuffer, contentLength);
            return parseValues(content);
        }

        private static Map<String, String> parseValues(String content) {
            Map<String, String> values = new LinkedHashMap<>();
            for (String line : content.split("\n")) {
                int separator = line.indexOf('=');
                if (separator >= 0) {
                    String key = line.substring(0, separator);
                    String value = line.substring(separator + 1);
                    values.put(key, value);
                }
            }
            return values;
        }

        private static String readAscii(ByteBuffer buffer, int length) {
            byte[] bytes = new byte[length];
            buffer.get(bytes);
            return new String(bytes, StandardCharsets.US_ASCII);
        }
    }

    /**
     * Loads the out-of-line tag values of the directories of a file, in one batched read for all of them.
     *
     * <p>The tile index arrays are left to {@link TileIndex}, which reads them by window. A value above
     * {@link CogLayout#MAX_LOADED_VALUE_BYTES} is left in the file as well. A value is also left there when loading it
     * would take the total for the file past {@link CogLayout#MAX_LOADED_FILE_BYTES}.
     */
    private static final class TagValueLoader {

        private TagValueLoader() {}

        /**
         * The IFDs with their loadable out-of-line values loaded.
         *
         * @param reader the reader of the file
         * @param header the file header
         * @param ifds the IFDs as walked, their out-of-line values unloaded
         * @return the IFDs with the values, in the order of {@code ifds}
         * @throws CogVerificationException if a value ends past the end of the file
         */
        static List<CogIfd> load(RangeReader reader, TiffHeader header, List<CogIfd> ifds) {
            List<PendingValue> pending = pendingValues(header, ifds);
            if (pending.isEmpty()) {
                return ifds;
            }
            read(reader, pending);
            return withValues(ifds, pending);
        }

        /** The loadable values fitting the limit of the file, taken from the smallest up. */
        private static List<PendingValue> pendingValues(TiffHeader header, List<CogIfd> ifds) {
            List<Loadable> smallestFirst = loadableValues(header, ifds);
            smallestFirst.sort(Comparator.comparingLong(Loadable::byteLength));
            List<PendingValue> pending = new ArrayList<>();
            long remaining = CogLayout.MAX_LOADED_FILE_BYTES;
            for (Loadable value : smallestFirst) {
                if (value.byteLength() > remaining) {
                    break;
                }
                remaining -= value.byteLength();
                pending.add(value.pending());
            }
            return pending;
        }

        private static List<Loadable> loadableValues(TiffHeader header, List<CogIfd> ifds) {
            List<Loadable> loadable = new ArrayList<>();
            for (int ifd = 0; ifd < ifds.size(); ifd++) {
                List<IfdEntry> entries = ifds.get(ifd).table().entries();
                for (int position = 0; position < entries.size(); position++) {
                    IfdEntry entry = entries.get(position);
                    if (isLoadable(entry, header)) {
                        loadable.add(new Loadable(ifd, position, entry));
                    }
                }
            }
            return loadable;
        }

        private static boolean isLoadable(IfdEntry entry, TiffHeader header) {
            if (entry.isInline(header.bigTiff()) || isTileIndexArray(entry.tag())) {
                return false;
            }
            return entry.valueByteLength() <= CogLayout.MAX_LOADED_VALUE_BYTES;
        }

        private static boolean isTileIndexArray(int tag) {
            return tag == TiffTag.TILE_OFFSETS || tag == TiffTag.TILE_BYTE_COUNTS;
        }

        private static void read(RangeReader reader, List<PendingValue> pending) {
            List<RangeRequest> requests =
                    pending.stream().map(PendingValue::request).toList();
            BatchReadResult read = reader.readRanges(requests);
            for (int request = 0; request < pending.size(); request++) {
                pending.get(request).requireComplete(read.bytesRead(request));
            }
        }

        /** Each IFD with a pending value gets a table whose entries hold the values read. */
        private static List<CogIfd> withValues(List<CogIfd> ifds, List<PendingValue> pending) {
            List<List<IfdEntry>> entriesPerIfd = new ArrayList<>(ifds.size());
            for (CogIfd ifd : ifds) {
                entriesPerIfd.add(new ArrayList<>(ifd.table().entries()));
            }
            for (PendingValue value : pending) {
                entriesPerIfd.get(value.ifd()).set(value.position(), value.entry().withValue(value.bytes()));
            }
            List<CogIfd> loaded = new ArrayList<>(ifds.size());
            for (int ifd = 0; ifd < ifds.size(); ifd++) {
                CogIfd walked = ifds.get(ifd);
                loaded.add(walked.withTable(walked.table().withEntries(entriesPerIfd.get(ifd))));
            }
            return List.copyOf(loaded);
        }

        /**
         * A value small enough to load, before the limit of the file is applied. Its buffer is allocated only once it
         * is chosen.
         *
         * @param ifd the index of the IFD in the list being loaded
         * @param position the position of the entry in the table of the IFD
         * @param entry the entry, its value unloaded
         */
        private record Loadable(int ifd, int position, IfdEntry entry) {

            long byteLength() {
                return entry.valueByteLength();
            }

            PendingValue pending() {
                return new PendingValue(ifd, position, entry, new byte[(int) byteLength()]);
            }
        }

        /**
         * One value to read.
         *
         * @param ifd the index of the IFD in the list being loaded
         * @param position the position of the entry in the table of the IFD
         * @param entry the entry, its value unloaded
         * @param bytes the buffer receiving the value
         */
        @SuppressWarnings("java:S6218") // never compared or used as a key
        private record PendingValue(int ifd, int position, IfdEntry entry, byte[] bytes) {

            RangeRequest request() {
                return RangeRequest.of(entry.valueOrOffset(), bytes.length, ByteBuffer.wrap(bytes));
            }

            void requireComplete(int bytesRead) {
                if (bytesRead != bytes.length) {
                    throw new CogVerificationException("tag " + entry.tag() + " declares a " + bytes.length
                            + " byte value at offset " + entry.valueOrOffset() + " but only " + bytesRead
                            + " bytes are readable there");
                }
            }
        }
    }
}
