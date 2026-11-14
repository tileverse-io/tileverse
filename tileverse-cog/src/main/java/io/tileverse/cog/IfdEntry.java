/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * One Image File Directory entry, decoded from its 12-byte classic TIFF or 20-byte BigTIFF record, with its value once
 * loaded.
 *
 * <p>An inline value comes with the record. An out-of-line value lies elsewhere in the file: the directory walk loads
 * it with {@link #withValue(byte[])}, except for the tile index arrays and for values too large to keep.
 *
 * @param tag the field tag, see {@link TiffTag}
 * @param type the field type, see the {@code TYPE_*} constants in {@link TiffTag}
 * @param count the number of elements in the value
 * @param valueOrOffset the value slot read as an unsigned integer: the value itself when {@link #isInline(boolean)},
 *     otherwise the file offset of the value
 * @param value the bytes of the value, exactly {@link #valueByteLength()} of them, as stored in the file; null until an
 *     out-of-line value is loaded
 */
@SuppressWarnings("java:S6218") // never compared or used as a key
record IfdEntry(int tag, int type, long count, long valueOrOffset, byte[] value) {

    /**
     * The byte length of the value: {@code count} elements of {@code type}.
     *
     * @return the value's byte length
     */
    public long valueByteLength() {
        return count * TiffTag.typeSize(type);
    }

    /**
     * Whether the value fits in the entry's own value slot: 8 bytes in BigTIFF, 4 in classic TIFF.
     *
     * @param bigTiff whether the entry comes from a BigTIFF file
     * @return true if {@link #valueByteLength()} fits the slot
     */
    public boolean isInline(boolean bigTiff) {
        int slotSize = bigTiff ? 8 : 4;
        return valueByteLength() <= slotSize;
    }

    /**
     * Whether the value is at hand: inline, or loaded from the file.
     *
     * @return true if {@link #value()} holds the value
     */
    public boolean hasValue() {
        return value != null;
    }

    /**
     * Whether the elements are the integers decoded by {@link #asLong(int, ByteOrder)}: SHORT, LONG or LONG8.
     *
     * @return true for an integer field type
     */
    public boolean holdsIntegers() {
        return type == TiffTag.TYPE_SHORT || type == TiffTag.TYPE_LONG || type == TiffTag.TYPE_LONG8;
    }

    /**
     * This entry with its out-of-line value loaded.
     *
     * @param loaded the bytes of the value as stored in the file
     * @return the entry with the value
     * @throws IllegalArgumentException if {@code loaded} has not {@link #valueByteLength()} bytes
     */
    public IfdEntry withValue(byte[] loaded) {
        if (loaded.length != valueByteLength()) {
            throw new IllegalArgumentException("entry " + tag + " declares a " + valueByteLength() + " byte value; got "
                    + loaded.length + " bytes");
        }
        return new IfdEntry(tag, type, count, valueOrOffset, loaded);
    }

    /**
     * Decodes one SHORT, LONG, or LONG8 element of the value.
     *
     * @param index the zero-based element index
     * @param order the byte order of the file
     * @return the element value, widened to {@code long}
     * @throws IllegalStateException if the value is not loaded
     * @throws CogVerificationException if {@code type} is not SHORT, LONG, or LONG8, or if the value has no element at
     *     {@code index}: the file declares another value than the one its tag requires
     */
    public long asLong(int index, ByteOrder order) {
        if (!hasValue()) {
            throw new IllegalStateException("entry " + tag + " value is not loaded; read " + valueByteLength()
                    + " bytes at offset " + valueOrOffset + " first");
        }
        if (index >= count) {
            throw new CogVerificationException(
                    "tag " + tag + " declares " + count + " elements, and element " + index + " is required");
        }
        int elementSize = TiffTag.typeSize(type);
        int elementOffset = index * elementSize;
        ByteBuffer buffer = ByteBuffer.wrap(value).order(order);
        return switch (type) {
            case TiffTag.TYPE_SHORT -> Short.toUnsignedLong(buffer.getShort(elementOffset));
            case TiffTag.TYPE_LONG -> Integer.toUnsignedLong(buffer.getInt(elementOffset));
            case TiffTag.TYPE_LONG8 -> buffer.getLong(elementOffset);
            default ->
                throw new CogVerificationException(
                        "tag " + tag + " has the field type " + type + ", where SHORT, LONG or LONG8 is required");
        };
    }
}
