/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.nio.ByteBuffer;

/** TIFF 6.0 and BigTIFF field tag numbers, field type numbers, and the byte size of each field type. */
final class TiffTag {

    private TiffTag() {}

    public static final int NEW_SUBFILE_TYPE = 254;
    public static final int IMAGE_WIDTH = 256;
    public static final int IMAGE_LENGTH = 257;
    public static final int BITS_PER_SAMPLE = 258;
    public static final int COMPRESSION = 259;
    public static final int PHOTOMETRIC = 262;
    public static final int STRIP_OFFSETS = 273;
    public static final int SAMPLES_PER_PIXEL = 277;
    public static final int ROWS_PER_STRIP = 278;
    public static final int STRIP_BYTE_COUNTS = 279;
    public static final int PLANAR_CONFIGURATION = 284;
    public static final int TILE_WIDTH = 322;
    public static final int TILE_LENGTH = 323;
    public static final int TILE_OFFSETS = 324;
    public static final int TILE_BYTE_COUNTS = 325;
    public static final int SUB_IFDS = 330;
    public static final int SAMPLE_FORMAT = 339;
    public static final int MODEL_PIXEL_SCALE = 33550;
    public static final int MODEL_TRANSFORMATION = 34264;
    public static final int EXIF_IFD = 34665;
    public static final int GEO_KEY_DIRECTORY = 34735;
    public static final int GPS_INFO_IFD = 34853;

    private static final int TYPE_BYTE = 1;
    private static final int TYPE_ASCII = 2;
    public static final int TYPE_SHORT = 3;
    public static final int TYPE_LONG = 4;
    private static final int TYPE_RATIONAL = 5;
    private static final int TYPE_SBYTE = 6;
    private static final int TYPE_UNDEFINED = 7;
    private static final int TYPE_SSHORT = 8;
    private static final int TYPE_SLONG = 9;
    private static final int TYPE_SRATIONAL = 10;
    private static final int TYPE_FLOAT = 11;
    public static final int TYPE_DOUBLE = 12;

    /** The offset of a child directory, as in a {@code SubIFDs} tag. */
    private static final int TYPE_IFD = 13;

    public static final int TYPE_LONG8 = 16;
    private static final int TYPE_SLONG8 = 17;
    private static final int TYPE_IFD8 = 18;

    /**
     * The byte size of one element of the given TIFF or BigTIFF field type.
     *
     * @param type a TIFF 6.0 field type (1-12), the IFD type (13), or a BigTIFF field type (16-18)
     * @return the element byte size
     * @throws CogVerificationException if {@code type} is not a recognized TIFF or BigTIFF field type
     */
    public static int typeSize(int type) {
        return switch (type) {
            case TYPE_BYTE, TYPE_ASCII, TYPE_SBYTE, TYPE_UNDEFINED -> 1;
            case TYPE_SHORT, TYPE_SSHORT -> 2;
            case TYPE_LONG, TYPE_SLONG, TYPE_FLOAT, TYPE_IFD -> 4;
            case TYPE_RATIONAL, TYPE_SRATIONAL, TYPE_DOUBLE, TYPE_LONG8, TYPE_SLONG8, TYPE_IFD8 -> 8;
            default -> throw new CogVerificationException("unsupported TIFF field type: " + type);
        };
    }

    /**
     * Decodes one SHORT, LONG, or LONG8 element at the buffer's position, advancing past it.
     *
     * @param buffer the buffer to read from, positioned at the element and in the file's byte order
     * @param type a SHORT, LONG, or LONG8 field type
     * @return the element, widened to {@code long}
     * @throws IllegalArgumentException if {@code type} is not SHORT, LONG, or LONG8
     */
    static long readElement(ByteBuffer buffer, int type) {
        return switch (type) {
            case TYPE_SHORT -> Short.toUnsignedLong(buffer.getShort());
            case TYPE_LONG -> Integer.toUnsignedLong(buffer.getInt());
            case TYPE_LONG8 -> buffer.getLong();
            default -> throw new IllegalArgumentException("unsupported TIFF field type for element decode: " + type);
        };
    }
}
