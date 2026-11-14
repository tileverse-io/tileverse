/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.storage.RangeReader;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/**
 * One Image File Directory (IFD) as stored on disk.
 *
 * @param offset the file offset of the entry count field
 * @param entries the entries, in on-disk order
 * @param nextIfdOffset the file offset of the next IFD, or 0 for the last one
 * @param tableByteLength the byte length of the entry count, the entries, and the next-IFD pointer together
 */
record IfdTable(long offset, List<IfdEntry> entries, long nextIfdOffset, long tableByteLength) {

    /**
     * The most entries an IFD may declare, the classic TIFF limit. The 8-byte BigTIFF count has no such ceiling, and a
     * corrupt one would size the table read at hundreds of megabytes.
     */
    private static final int MAX_ENTRY_COUNT = 65_535;

    /**
     * Reads and decodes the IFD at {@code offset}.
     *
     * @param reader the range reader to read from
     * @param header the file header
     * @param offset the file offset of the IFD's entry count field
     * @return the decoded IFD
     * @throws CogVerificationException if the IFD declares a negative count or more than 65,535 entries, if an entry
     *     declares a value ending past the largest file offset, or if the entry count or the table runs past the
     *     readable data
     */
    public static IfdTable read(RangeReader reader, TiffHeader header, long offset) {
        long entryCount = readEntryCount(reader, header, offset);
        requireEntryCountWithinCap(entryCount, offset);
        long entryTableOffset = offset + countFieldSize(header);
        int entryTableLength = Math.toIntExact(entryCount * entryRecordSize(header) + offsetFieldSize(header));

        ByteBuffer buffer = readEntryTableBytes(reader, header, offset, entryTableOffset, entryTableLength);
        List<IfdEntry> entries = decodeEntries(buffer, header, Math.toIntExact(entryCount));
        long nextIfdOffset = readOffsetField(buffer, header);
        long tableByteLength = (long) countFieldSize(header) + entryTableLength;

        return new IfdTable(offset, entries, nextIfdOffset, tableByteLength);
    }

    /**
     * Finds the entry with the given tag.
     *
     * @param tag the field tag to look for
     * @return the matching entry, or empty if this IFD has none
     */
    public Optional<IfdEntry> entry(int tag) {
        return entries.stream().filter(candidate -> candidate.tag() == tag).findFirst();
    }

    /**
     * This table with its entries replaced by {@code loaded}, the same entries with their values loaded.
     *
     * @param loaded the entries, in the order of {@link #entries()}
     * @return the table over {@code loaded}
     */
    public IfdTable withEntries(List<IfdEntry> loaded) {
        return new IfdTable(offset, List.copyOf(loaded), nextIfdOffset, tableByteLength);
    }

    private static long readEntryCount(RangeReader reader, TiffHeader header, long offset) {
        int expectedLength = countFieldSize(header);
        ByteBuffer buffer = reader.readRange(offset, expectedLength);
        buffer.flip();
        if (buffer.remaining() < expectedLength) {
            throw truncated(offset, "entry count", expectedLength, buffer.remaining());
        }
        buffer.order(header.byteOrder());
        return header.bigTiff() ? buffer.getLong() : Short.toUnsignedLong(buffer.getShort());
    }

    /** The count of a BigTIFF is read as a signed long: a corrupt one can be negative as well as huge. */
    private static void requireEntryCountWithinCap(long entryCount, long offset) {
        if (entryCount < 0 || entryCount > MAX_ENTRY_COUNT) {
            throw new CogVerificationException("IFD at offset " + offset + " declares " + entryCount
                    + " entries, outside the range of 0 to " + MAX_ENTRY_COUNT);
        }
    }

    private static ByteBuffer readEntryTableBytes(
            RangeReader reader, TiffHeader header, long ifdOffset, long entryTableOffset, int expectedLength) {
        ByteBuffer buffer = reader.readRange(entryTableOffset, expectedLength);
        buffer.flip();
        if (buffer.remaining() < expectedLength) {
            throw truncated(ifdOffset, "entry table", expectedLength, buffer.remaining());
        }
        return buffer.order(header.byteOrder());
    }

    private static CogVerificationException truncated(long ifdOffset, String part, int expectedLength, int readLength) {
        return new CogVerificationException("truncated IFD at offset " + ifdOffset + ": expected " + expectedLength
                + " bytes of " + part + " but read only " + readLength);
    }

    private static List<IfdEntry> decodeEntries(ByteBuffer buffer, TiffHeader header, int entryCount) {
        List<IfdEntry> entries = new ArrayList<>(entryCount);
        for (int i = 0; i < entryCount; i++) {
            entries.add(decodeEntry(buffer, header));
        }
        return entries;
    }

    /** An inline value is the start of the slot. An out-of-line value is loaded later, by the directory walk. */
    private static IfdEntry decodeEntry(ByteBuffer buffer, TiffHeader header) {
        int tag = Short.toUnsignedInt(buffer.getShort());
        int type = Short.toUnsignedInt(buffer.getShort());
        long count = header.bigTiff() ? buffer.getLong() : Integer.toUnsignedLong(buffer.getInt());
        byte[] slot = new byte[offsetFieldSize(header)];
        buffer.get(slot);
        long valueOrOffset = decodeValueOrOffset(slot, header);
        requireValueLength(tag, type, count);
        IfdEntry entry = new IfdEntry(tag, type, count, valueOrOffset, null);
        if (entry.isInline(header.bigTiff())) {
            return entry.withValue(Arrays.copyOf(slot, Math.toIntExact(entry.valueByteLength())));
        }
        requireValueExtent(entry);
        return entry;
    }

    /**
     * Requires the length of a value to fit a signed long. The count of a BigTIFF entry is unsigned in the file. A
     * corrupt one reads as negative, or wraps around once multiplied by the size of an element.
     */
    private static void requireValueLength(int tag, int type, long count) {
        int elementSize = TiffTag.typeSize(type);
        if (count < 0 || count > Long.MAX_VALUE / elementSize) {
            throw new CogVerificationException("tag " + tag + " declares " + Long.toUnsignedString(count)
                    + " elements of " + elementSize + " bytes, more than a file can hold");
        }
    }

    /** Requires an out-of-line value to start and end within the offsets of a signed long. */
    private static void requireValueExtent(IfdEntry entry) {
        long offset = entry.valueOrOffset();
        long length = entry.valueByteLength();
        if (offset < 0 || offset > Long.MAX_VALUE - length) {
            throw new CogVerificationException("tag " + entry.tag() + " declares a " + length + " byte value at offset "
                    + Long.toUnsignedString(offset) + ", past the largest offset of a file");
        }
    }

    private static long decodeValueOrOffset(byte[] slot, TiffHeader header) {
        ByteBuffer buffer = ByteBuffer.wrap(slot).order(header.byteOrder());
        return header.bigTiff() ? buffer.getLong() : Integer.toUnsignedLong(buffer.getInt());
    }

    private static long readOffsetField(ByteBuffer buffer, TiffHeader header) {
        return header.bigTiff() ? buffer.getLong() : Integer.toUnsignedLong(buffer.getInt());
    }

    private static int countFieldSize(TiffHeader header) {
        return header.bigTiff() ? 8 : 2;
    }

    private static int entryRecordSize(TiffHeader header) {
        return header.bigTiff() ? 20 : 12;
    }

    private static int offsetFieldSize(TiffHeader header) {
        return header.bigTiff() ? 8 : 4;
    }
}
