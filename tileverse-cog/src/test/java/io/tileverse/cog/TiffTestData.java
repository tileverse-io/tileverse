/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Builds minimal valid TIFF or BigTIFF byte arrays, one Image File Directory (IFD) at a time, in either byte order.
 *
 * <p>{@link #build()} writes the header, the chained IFD entry tables, the out-of-line values of entries too big for
 * their value slot, and a block of filler bytes standing in for tile data. The tables come first and the values after
 * the last table, unless {@link #valuesAfterEachIfd()} asks for the values of each IFD right after its table.
 */
public final class TiffTestData {

    private static final int CLASSIC_HEADER_LENGTH = 8;
    private static final int BIGTIFF_HEADER_LENGTH = 16;
    private static final int FAKE_TILE_BYTES_LENGTH = 32;
    private static final String GHOST_SIZE_MARKER = "GDAL_STRUCTURAL_METADATA_SIZE=";
    private static final String GHOST_SIZE_SUFFIX = " bytes\n";

    private final ByteOrder byteOrder;
    private final boolean bigTiff;
    private final List<List<Entry>> ifds = new ArrayList<>();
    private byte[] ghostBytes = new byte[0];
    private boolean valuesAfterEachIfd;

    private TiffTestData(ByteOrder byteOrder, boolean bigTiff) {
        this.byteOrder = byteOrder;
        this.bigTiff = bigTiff;
    }

    /**
     * Starts a builder for a classic (32-bit offset) TIFF byte array.
     *
     * @param byteOrder the byte order to encode the file in
     * @return a new builder
     */
    public static TiffTestData classic(ByteOrder byteOrder) {
        return new TiffTestData(byteOrder, false);
    }

    /**
     * Starts a builder for a BigTIFF (64-bit offset) byte array.
     *
     * @param byteOrder the byte order to encode the file in
     * @return a new builder
     */
    public static TiffTestData bigTiff(ByteOrder byteOrder) {
        return new TiffTestData(byteOrder, true);
    }

    /**
     * Describes one IFD entry to build: a tag, a field type, and the values to encode.
     *
     * @param tag the field tag
     * @param type the field type
     * @param values the field's values, encoded as {@code type}-sized elements; a DOUBLE value is given as its raw bits
     */
    public static Entry entry(int tag, int type, long[] values) {
        return new Entry(tag, type, values);
    }

    /**
     * Appends one IFD built from the given entries, chained after any IFD appended before it.
     *
     * @param entries the IFD's entries, in the order they are written
     * @return this builder
     */
    public TiffTestData ifd(Entry... entries) {
        ifds.add(List.of(entries));
        return this;
    }

    /**
     * Sets the GDAL structural metadata ("ghost") area between the header and the first IFD: the
     * {@code GDAL_STRUCTURAL_METADATA_SIZE=NNNNNN bytes} marker line written by GDAL's COG driver, then the given
     * lines.
     *
     * @param entries the ghost area's {@code KEY=VALUE} lines, in the order they are written
     * @return this builder
     */
    public TiffTestData ghost(String... entries) {
        this.ghostBytes = buildGhostArea(entries);
        return this;
    }

    /**
     * Writes the out-of-line values of each IFD right after its table, and the next table after those values, as TIFF
     * writers other than GDAL may do.
     *
     * @return this builder
     */
    public TiffTestData valuesAfterEachIfd() {
        this.valuesAfterEachIfd = true;
        return this;
    }

    /**
     * Lays out and encodes the file described so far.
     *
     * @return the encoded TIFF or BigTIFF bytes
     */
    public byte[] build() {
        List<PlacedIfd> placedIfds = valuesAfterEachIfd ? placeValuesAfterEachTable() : placeTablesFirst();
        long metadataEnd = metadataEnd(placedIfds);

        ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(metadataEnd + FAKE_TILE_BYTES_LENGTH))
                .order(byteOrder);
        writeHeader(buffer, placedIfds.isEmpty() ? 0 : placedIfds.get(0).tableOffset());
        writeGhostArea(buffer);
        writeIfds(buffer, placedIfds);
        buffer.position(Math.toIntExact(metadataEnd));
        writeFakeTileBytes(buffer);
        return buffer.array();
    }

    private int headerLength() {
        return bigTiff ? BIGTIFF_HEADER_LENGTH : CLASSIC_HEADER_LENGTH;
    }

    private int countFieldSize() {
        return bigTiff ? 8 : 2;
    }

    private int entryRecordSize() {
        return bigTiff ? 20 : 12;
    }

    private int offsetFieldSize() {
        return bigTiff ? 8 : 4;
    }

    private int ifdTableByteLength(int entryCount) {
        return countFieldSize() + entryCount * entryRecordSize() + offsetFieldSize();
    }

    private long postHeaderOffset() {
        return headerLength() + ghostBytes.length;
    }

    /** Places the IFD tables one after the other, then the out-of-line values of each IFD in turn. */
    private List<PlacedIfd> placeTablesFirst() {
        List<Long> tableOffsets = new ArrayList<>();
        long cursor = postHeaderOffset();
        for (List<Entry> entries : ifds) {
            tableOffsets.add(cursor);
            cursor += ifdTableByteLength(entries.size());
        }
        List<PlacedIfd> placed = new ArrayList<>();
        for (int i = 0; i < ifds.size(); i++) {
            PlacedIfd ifd = new PlacedIfd(tableOffsets.get(i), cursor, packEntries(ifds.get(i), cursor));
            placed.add(ifd);
            cursor = ifd.valuesEnd();
        }
        return placed;
    }

    /** Places each IFD table right after the out-of-line values of the IFD before it. */
    private List<PlacedIfd> placeValuesAfterEachTable() {
        List<PlacedIfd> placed = new ArrayList<>();
        long cursor = postHeaderOffset();
        for (List<Entry> entries : ifds) {
            long valuesOffset = cursor + ifdTableByteLength(entries.size());
            PlacedIfd ifd = new PlacedIfd(cursor, valuesOffset, packEntries(entries, valuesOffset));
            placed.add(ifd);
            cursor = ifd.valuesEnd();
        }
        return placed;
    }

    private List<PackedEntry> packEntries(List<Entry> entries, long valuesOffset) {
        List<PackedEntry> packed = new ArrayList<>();
        long cursor = valuesOffset;
        for (Entry entry : entries) {
            PackedEntry packedEntry = packEntry(entry, cursor);
            packed.add(packedEntry);
            cursor += packedEntry.outOfLineLength();
        }
        return packed;
    }

    /** The end of the values of the last IFD, or of the header and ghost area when there is no IFD. */
    private long metadataEnd(List<PlacedIfd> placedIfds) {
        if (placedIfds.isEmpty()) {
            return postHeaderOffset();
        }
        return placedIfds.get(placedIfds.size() - 1).valuesEnd();
    }

    private PackedEntry packEntry(Entry entry, long outOfLineOffset) {
        byte[] packedValues = packValues(entry);
        if (packedValues.length <= offsetFieldSize()) {
            byte[] valueSlot = Arrays.copyOf(packedValues, offsetFieldSize());
            return new PackedEntry(entry.tag(), entry.type(), entry.values().length, valueSlot, null);
        }
        byte[] valueSlot = encodeOffset(outOfLineOffset);
        return new PackedEntry(entry.tag(), entry.type(), entry.values().length, valueSlot, packedValues);
    }

    private byte[] encodeOffset(long offset) {
        ByteBuffer buffer = ByteBuffer.allocate(offsetFieldSize()).order(byteOrder);
        if (bigTiff) {
            buffer.putLong(offset);
        } else {
            buffer.putInt((int) offset);
        }
        return buffer.array();
    }

    private byte[] packValues(Entry entry) {
        int elementSize = TiffTag.typeSize(entry.type());
        ByteBuffer buffer =
                ByteBuffer.allocate(entry.values().length * elementSize).order(byteOrder);
        for (long value : entry.values()) {
            putElement(buffer, entry.type(), value);
        }
        return buffer.array();
    }

    private void putElement(ByteBuffer buffer, int type, long value) {
        switch (type) {
            case TiffTag.TYPE_SHORT -> buffer.putShort((short) value);
            case TiffTag.TYPE_LONG -> buffer.putInt((int) value);
            case TiffTag.TYPE_LONG8, TiffTag.TYPE_DOUBLE -> buffer.putLong(value);
            default ->
                throw new IllegalArgumentException(
                        "TiffTestData supports SHORT, LONG, LONG8, and DOUBLE values only; got type " + type);
        }
    }

    private void writeHeader(ByteBuffer buffer, long firstIfdOffset) {
        byte orderMark = (byte) (byteOrder == ByteOrder.LITTLE_ENDIAN ? 'I' : 'M');
        buffer.put(orderMark);
        buffer.put(orderMark);
        if (bigTiff) {
            buffer.putShort((short) 43);
            buffer.putShort((short) 8);
            buffer.putShort((short) 0);
            buffer.putLong(firstIfdOffset);
        } else {
            buffer.putShort((short) 42);
            buffer.putInt((int) firstIfdOffset);
        }
    }

    private void writeGhostArea(ByteBuffer buffer) {
        buffer.put(ghostBytes);
    }

    private static byte[] buildGhostArea(String[] entries) {
        StringBuilder content = new StringBuilder();
        for (String entry : entries) {
            content.append(entry).append('\n');
        }
        byte[] contentBytes = content.toString().getBytes(StandardCharsets.US_ASCII);
        String sizeField = String.format(Locale.ROOT, "%6d", contentBytes.length);
        String markerLine = GHOST_SIZE_MARKER + sizeField + GHOST_SIZE_SUFFIX;
        byte[] markerBytes = markerLine.getBytes(StandardCharsets.US_ASCII);

        byte[] ghostArea = new byte[markerBytes.length + contentBytes.length];
        System.arraycopy(markerBytes, 0, ghostArea, 0, markerBytes.length);
        System.arraycopy(contentBytes, 0, ghostArea, markerBytes.length, contentBytes.length);
        return ghostArea;
    }

    private void writeIfds(ByteBuffer buffer, List<PlacedIfd> placedIfds) {
        for (int i = 0; i < placedIfds.size(); i++) {
            PlacedIfd ifd = placedIfds.get(i);
            long nextIfdOffset =
                    i + 1 < placedIfds.size() ? placedIfds.get(i + 1).tableOffset() : 0;
            buffer.position(Math.toIntExact(ifd.tableOffset()));
            writeIfdTable(buffer, ifd.entries(), nextIfdOffset);
            buffer.position(Math.toIntExact(ifd.valuesOffset()));
            writeOutOfLineValues(buffer, ifd.entries());
        }
    }

    private void writeIfdTable(ByteBuffer buffer, List<PackedEntry> entries, long nextIfdOffset) {
        writeEntryCount(buffer, entries.size());
        for (PackedEntry entry : entries) {
            writeEntry(buffer, entry);
        }
        writeOffsetField(buffer, nextIfdOffset);
    }

    private void writeEntryCount(ByteBuffer buffer, int count) {
        if (bigTiff) {
            buffer.putLong(count);
        } else {
            buffer.putShort((short) count);
        }
    }

    private void writeEntry(ByteBuffer buffer, PackedEntry entry) {
        buffer.putShort((short) entry.tag());
        buffer.putShort((short) entry.type());
        writeOffsetField(buffer, entry.count());
        buffer.put(entry.valueSlot());
    }

    private void writeOffsetField(ByteBuffer buffer, long value) {
        if (bigTiff) {
            buffer.putLong(value);
        } else {
            buffer.putInt((int) value);
        }
    }

    private void writeOutOfLineValues(ByteBuffer buffer, List<PackedEntry> entries) {
        for (PackedEntry entry : entries) {
            if (entry.outOfLineBytes() != null) {
                buffer.put(entry.outOfLineBytes());
            }
        }
    }

    private void writeFakeTileBytes(ByteBuffer buffer) {
        byte[] fakeTileBytes = new byte[FAKE_TILE_BYTES_LENGTH];
        for (int i = 0; i < fakeTileBytes.length; i++) {
            fakeTileBytes[i] = (byte) i;
        }
        buffer.put(fakeTileBytes);
    }

    /** One IFD entry to build, before layout: a tag, a field type, and its values. */
    public record Entry(int tag, int type, long[] values) {}

    /** One IFD after layout: where its table and its out-of-line values start, and its packed entries. */
    private record PlacedIfd(long tableOffset, long valuesOffset, List<PackedEntry> entries) {

        long valuesEnd() {
            long end = valuesOffset;
            for (PackedEntry entry : entries) {
                end += entry.outOfLineLength();
            }
            return end;
        }
    }

    /** One IFD entry after layout: its encoded value/offset slot, and its out-of-line bytes if it has any. */
    private record PackedEntry(int tag, int type, int count, byte[] valueSlot, byte[] outOfLineBytes) {

        long outOfLineLength() {
            return outOfLineBytes == null ? 0 : outOfLineBytes.length;
        }
    }
}
