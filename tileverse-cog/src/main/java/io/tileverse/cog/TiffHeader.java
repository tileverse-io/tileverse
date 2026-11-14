/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.cog.CogVerificationException.Reason;
import io.tileverse.storage.RangeReader;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * The 8-byte classic TIFF or 16-byte BigTIFF file header.
 *
 * @param byteOrder the byte order of the rest of the file
 * @param bigTiff whether the file is BigTIFF (8-byte offsets) rather than classic TIFF (4-byte offsets)
 * @param firstIfdOffset the file offset of the first IFD
 */
record TiffHeader(ByteOrder byteOrder, boolean bigTiff, long firstIfdOffset) {

    private static final int CLASSIC_HEADER_LENGTH = 8;

    /** The length of a BigTIFF header, the longer of the two: a read this long holds either. */
    private static final int MAX_HEADER_LENGTH = 16;

    private static final int CLASSIC_MAGIC = 42;
    private static final int BIGTIFF_MAGIC = 43;
    private static final short BIGTIFF_OFFSET_SIZE = 8;
    private static final short BIGTIFF_RESERVED = 0;

    /**
     * Reads and verifies the file header.
     *
     * @param reader the range reader to read from
     * @return the decoded header
     * @throws CogVerificationException if the file is shorter than its header, the byte-order mark or magic number is
     *     not TIFF or BigTIFF, or the BigTIFF header is malformed
     */
    public static TiffHeader read(RangeReader reader) {
        ByteBuffer buffer = reader.readRange(0, MAX_HEADER_LENGTH);
        buffer.flip();
        requireHeaderBytes(buffer, CLASSIC_HEADER_LENGTH);
        ByteOrder byteOrder = readByteOrderMark(buffer);
        buffer.order(byteOrder);
        int magic = Short.toUnsignedInt(buffer.getShort());
        return switch (magic) {
            case CLASSIC_MAGIC -> readClassicHeader(buffer, byteOrder);
            case BIGTIFF_MAGIC -> readBigTiffHeader(buffer, byteOrder);
            default ->
                throw new CogVerificationException(
                        Reason.NOT_TIFF, "not a TIFF/BigTIFF: unrecognized magic number " + magic);
        };
    }

    /**
     * A file shorter than its header is not a TIFF. Reading past its end would otherwise fail with a
     * BufferUnderflowException instead of a rejection.
     */
    private static void requireHeaderBytes(ByteBuffer buffer, int headerLength) {
        if (buffer.limit() < headerLength) {
            throw new CogVerificationException(
                    Reason.NOT_TIFF,
                    "not a TIFF/BigTIFF: a " + buffer.limit() + "-byte file is shorter than a TIFF header");
        }
    }

    private static ByteOrder readByteOrderMark(ByteBuffer buffer) {
        byte first = buffer.get();
        byte second = buffer.get();
        if (first == 'I' && second == 'I') {
            return ByteOrder.LITTLE_ENDIAN;
        }
        if (first == 'M' && second == 'M') {
            return ByteOrder.BIG_ENDIAN;
        }
        throw new CogVerificationException(Reason.NOT_TIFF, "not a TIFF/BigTIFF: bad byte-order mark");
    }

    private static TiffHeader readClassicHeader(ByteBuffer buffer, ByteOrder byteOrder) {
        long firstIfdOffset = Integer.toUnsignedLong(buffer.getInt());
        return new TiffHeader(byteOrder, false, firstIfdOffset);
    }

    private static TiffHeader readBigTiffHeader(ByteBuffer buffer, ByteOrder byteOrder) {
        requireHeaderBytes(buffer, MAX_HEADER_LENGTH);
        short offsetSize = buffer.getShort();
        short reserved = buffer.getShort();
        if (offsetSize != BIGTIFF_OFFSET_SIZE || reserved != BIGTIFF_RESERVED) {
            throw new CogVerificationException(
                    Reason.NOT_TIFF,
                    "not a TIFF/BigTIFF: malformed BigTIFF header (offset size " + offsetSize + ", reserved " + reserved
                            + ")");
        }
        long firstIfdOffset = buffer.getLong();
        return new TiffHeader(byteOrder, true, firstIfdOffset);
    }
}
