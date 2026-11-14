/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@SuppressWarnings("java:S5778") // the lambdas build the arguments of the call under test inline
class IfdTableTest {

    private static final int BIGTIFF_FIRST_ENTRY = 16 + 8;
    private static final int BIGTIFF_COUNT_FIELD = 4;
    private static final int BIGTIFF_VALUE_FIELD = 12;
    private static final int CLASSIC_FIRST_ENTRY = 8 + 2;
    private static final int TYPE_FIELD = 2;
    private static final int TYPE_IFD = 13;

    @ParameterizedTest
    @MethodSource("flavors")
    void readsInlineAndOutOfLineEntries(ByteOrder order, boolean bigTiff) {
        long[] tileOffsetValues = {1000, 2000, 3000, 4000};
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(
                        TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_SHORT, new long[] {256}),
                        TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, tileOffsetValues))
                .build();

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));
        IfdTable table = IfdTable.read(new ByteArrayRangeReader(bytes), header, header.firstIfdOffset());

        assertThat(table.offset()).isEqualTo(header.firstIfdOffset());
        assertThat(table.entries()).hasSize(3);
        assertThat(table.nextIfdOffset()).isZero();

        int headerLength = bigTiff ? 16 : 8;
        int entryRecordSize = bigTiff ? 20 : 12;
        int countFieldSize = bigTiff ? 8 : 2;
        int nextFieldSize = bigTiff ? 8 : 4;
        long expectedTableByteLength = countFieldSize + 3L * entryRecordSize + nextFieldSize;
        assertThat(table.tableByteLength()).isEqualTo(expectedTableByteLength);

        long expectedOutOfLineOffset = headerLength + expectedTableByteLength;

        IfdEntry widthEntry = table.entry(TiffTag.IMAGE_WIDTH).orElseThrow();
        assertThat(widthEntry.tag()).isEqualTo(TiffTag.IMAGE_WIDTH);
        assertThat(widthEntry.type()).isEqualTo(TiffTag.TYPE_LONG);
        assertThat(widthEntry.count()).isEqualTo(1);
        assertThat(widthEntry.isInline(bigTiff)).isTrue();
        assertThat(widthEntry.asLong(0, order)).isEqualTo(512L);

        IfdEntry lengthEntry = table.entry(TiffTag.IMAGE_LENGTH).orElseThrow();
        assertThat(lengthEntry.type()).isEqualTo(TiffTag.TYPE_SHORT);
        assertThat(lengthEntry.count()).isEqualTo(1);
        assertThat(lengthEntry.isInline(bigTiff)).isTrue();
        assertThat(lengthEntry.asLong(0, order)).isEqualTo(256L);

        IfdEntry tileOffsetsEntry = table.entry(TiffTag.TILE_OFFSETS).orElseThrow();
        assertThat(tileOffsetsEntry.type()).isEqualTo(TiffTag.TYPE_LONG);
        assertThat(tileOffsetsEntry.count()).isEqualTo(tileOffsetValues.length);
        assertThat(tileOffsetsEntry.isInline(bigTiff)).isFalse();
        assertThat(tileOffsetsEntry.valueOrOffset()).isEqualTo(expectedOutOfLineOffset);

        assertThat(table.entry(TiffTag.COMPRESSION)).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("byteOrders")
    void decodesInlineLong8Value(ByteOrder order) {
        byte[] bytes = TiffTestData.bigTiff(order)
                .ifd(TiffTestData.entry(TiffTag.STRIP_BYTE_COUNTS, TiffTag.TYPE_LONG8, new long[] {123456789012L}))
                .build();

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));
        IfdTable table = IfdTable.read(new ByteArrayRangeReader(bytes), header, header.firstIfdOffset());

        IfdEntry entry = table.entry(TiffTag.STRIP_BYTE_COUNTS).orElseThrow();
        assertThat(entry.type()).isEqualTo(TiffTag.TYPE_LONG8);
        assertThat(entry.isInline(true)).isTrue();
        assertThat(entry.asLong(0, order)).isEqualTo(123456789012L);
    }

    @ParameterizedTest
    @MethodSource("byteOrders")
    void decodesMultiElementInlineArray(ByteOrder order) {
        long[] bitsPerSample = {8, 16, 32};
        byte[] bytes = TiffTestData.bigTiff(order)
                .ifd(TiffTestData.entry(TiffTag.BITS_PER_SAMPLE, TiffTag.TYPE_SHORT, bitsPerSample))
                .build();

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));
        IfdTable table = IfdTable.read(new ByteArrayRangeReader(bytes), header, header.firstIfdOffset());

        IfdEntry entry = table.entry(TiffTag.BITS_PER_SAMPLE).orElseThrow();
        assertThat(entry.count()).isEqualTo(bitsPerSample.length);
        assertThat(entry.isInline(true)).isTrue();
        for (int index = 0; index < bitsPerSample.length; index++) {
            assertThat(entry.asLong(index, order)).isEqualTo(bitsPerSample[index]);
        }
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void anInlineValueIsAsLongAsItsType(ByteOrder order, boolean bigTiff) {
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_SHORT, new long[] {256}))
                .build();

        IfdEntry entry = readFirstTable(bytes).entry(TiffTag.IMAGE_LENGTH).orElseThrow();

        assertThat(entry.value()).hasSize(2);
        assertThat(entry.asLong(0, order)).isEqualTo(256L);
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void anOutOfLineValueIsLoadedLater(ByteOrder order, boolean bigTiff) {
        long[] offsets = {1000, 2000, 3000, 4000};
        byte[] bytes = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, offsets))
                .build();
        IfdEntry unloaded = readFirstTable(bytes).entry(TiffTag.TILE_OFFSETS).orElseThrow();
        int valueStart = Math.toIntExact(unloaded.valueOrOffset());
        byte[] value = Arrays.copyOfRange(bytes, valueStart, valueStart + 16);

        IfdEntry loaded = unloaded.withValue(value);

        assertThat(unloaded.value()).isNull();
        assertThatThrownBy(() -> unloaded.asLong(1, order)).isInstanceOf(IllegalStateException.class);
        assertThat(loaded.asLong(1, order)).isEqualTo(2000L);
    }

    private static IfdTable readFirstTable(byte[] bytes) {
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));
        return IfdTable.read(new ByteArrayRangeReader(bytes), header, header.firstIfdOffset());
    }

    @Test
    void detectsTruncatedEntryTable() {
        byte[] full = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(
                        TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}),
                        TiffTestData.entry(TiffTag.IMAGE_LENGTH, TiffTag.TYPE_LONG, new long[] {256}))
                .build();

        int classicHeaderLength = 8;
        int entryCount = 2;
        int fullTableLength = 2 + 12 * entryCount + 4;
        byte[] truncated = Arrays.copyOf(full, classicHeaderLength + fullTableLength - 1);

        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(truncated));

        assertThatThrownBy(() -> IfdTable.read(new ByteArrayRangeReader(truncated), header, header.firstIfdOffset()))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("truncat");
    }

    // the cuts leave the header whole and the entry count missing (8, 16) or partial (9, 23)
    @ParameterizedTest
    @MethodSource("cutsAtTheEntryCount")
    void rejectsAFileCutAtTheEntryCount(boolean bigTiff, int length) {
        ByteOrder order = ByteOrder.LITTLE_ENDIAN;
        byte[] full = (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}))
                .build();
        byte[] cut = Arrays.copyOf(full, length);
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(cut));

        assertThatThrownBy(() -> IfdTable.read(new ByteArrayRangeReader(cut), header, header.firstIfdOffset()))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("truncated IFD at offset " + header.firstIfdOffset());
    }

    /** Only BigTIFF can exceed the cap: classic TIFF's 16-bit entry count tops out at the cap itself, 65535. */
    @Test
    void bigTiffEntryCountAboveCapIsRejected() {
        byte[] bytes = TiffTestData.bigTiff(ByteOrder.LITTLE_ENDIAN)
                .ifd(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}))
                .build();
        long ifdOffset = TiffHeader.read(new ByteArrayRangeReader(bytes)).firstIfdOffset();

        long hugeCount = 20_000_000L;
        byte[] tampered = withEntryCount(bytes, ifdOffset, hugeCount);
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(tampered));

        assertThatThrownBy(() -> IfdTable.read(new ByteArrayRangeReader(tampered), header, ifdOffset))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining(Long.toString(hugeCount))
                .hasMessageContaining("65535");
    }

    // the 8-byte count of a BigTIFF is read as a signed long
    @Test
    void bigTiffNegativeEntryCountIsRejected() {
        byte[] bytes = TiffTestData.bigTiff(ByteOrder.LITTLE_ENDIAN)
                .ifd(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {256}))
                .build();
        long ifdOffset = TiffHeader.read(new ByteArrayRangeReader(bytes)).firstIfdOffset();
        byte[] tampered = withEntryCount(bytes, ifdOffset, -1);
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(tampered));

        assertThatThrownBy(() -> IfdTable.read(new ByteArrayRangeReader(tampered), header, ifdOffset))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("-1");
    }

    // 2^61 LONG8 elements make 2^64 bytes, a length wrapping to zero in a long
    @ParameterizedTest
    @ValueSource(longs = {1L << 61, -1})
    void anImpossibleValueCountIsRejected(long count) {
        byte[] bytes = TiffTestData.bigTiff(ByteOrder.LITTLE_ENDIAN)
                .ifd(TiffTestData.entry(TiffTag.STRIP_BYTE_COUNTS, TiffTag.TYPE_LONG8, new long[] {1}))
                .build();
        byte[] tampered = withFirstEntryLong(bytes, BIGTIFF_COUNT_FIELD, count);

        assertThatThrownBy(() -> readFirstTable(tampered))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("tag " + TiffTag.STRIP_BYTE_COUNTS);
    }

    // a value must start and end at offsets a signed long can hold
    @ParameterizedTest
    @ValueSource(longs = {Long.MAX_VALUE - 4, -8})
    void anImpossibleValueOffsetIsRejected(long offset) {
        long[] offsets = {1000, 2000, 3000, 4000};
        byte[] bytes = TiffTestData.bigTiff(ByteOrder.LITTLE_ENDIAN)
                .ifd(TiffTestData.entry(TiffTag.TILE_OFFSETS, TiffTag.TYPE_LONG, offsets))
                .build();
        byte[] tampered = withFirstEntryLong(bytes, BIGTIFF_VALUE_FIELD, offset);

        assertThatThrownBy(() -> readFirstTable(tampered))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("tag " + TiffTag.TILE_OFFSETS);
    }

    // type 13, IFD: the 4-byte offset of a child directory, as in a SubIFDs tag
    @Test
    void readsAnIfdTypeEntry() {
        byte[] bytes = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN)
                .ifd(TiffTestData.entry(TiffTag.SUB_IFDS, TiffTag.TYPE_LONG, new long[] {4096}))
                .build();
        byte[] retyped = Arrays.copyOf(bytes, bytes.length);
        ByteBuffer.wrap(retyped).order(ByteOrder.LITTLE_ENDIAN).putShort(CLASSIC_FIRST_ENTRY + TYPE_FIELD, (short)
                TYPE_IFD);

        IfdEntry entry = readFirstTable(retyped).entry(TiffTag.SUB_IFDS).orElseThrow();

        assertThat(entry.type()).isEqualTo(TYPE_IFD);
        assertThat(entry.isInline(false)).isTrue();
        assertThat(entry.valueOrOffset()).isEqualTo(4096);
    }

    /** Overwrites an 8-byte field of the first entry of the first IFD of a little-endian BigTIFF without ghost area. */
    private static byte[] withFirstEntryLong(byte[] bytes, int field, long value) {
        byte[] tampered = Arrays.copyOf(bytes, bytes.length);
        ByteBuffer.wrap(tampered).order(ByteOrder.LITTLE_ENDIAN).putLong(BIGTIFF_FIRST_ENTRY + field, value);
        return tampered;
    }

    /** Overwrites the 8-byte BigTIFF entry-count field at {@code ifdOffset} with {@code count}. */
    private static byte[] withEntryCount(byte[] bytes, long ifdOffset, long count) {
        byte[] tampered = Arrays.copyOf(bytes, bytes.length);
        ByteBuffer.wrap(tampered).order(ByteOrder.LITTLE_ENDIAN).putLong(Math.toIntExact(ifdOffset), count);
        return tampered;
    }

    static Stream<Arguments> flavors() {
        return Stream.of(
                Arguments.of(ByteOrder.LITTLE_ENDIAN, false),
                Arguments.of(ByteOrder.BIG_ENDIAN, false),
                Arguments.of(ByteOrder.LITTLE_ENDIAN, true),
                Arguments.of(ByteOrder.BIG_ENDIAN, true));
    }

    static Stream<ByteOrder> byteOrders() {
        return Stream.of(ByteOrder.LITTLE_ENDIAN, ByteOrder.BIG_ENDIAN);
    }

    static Stream<Arguments> cutsAtTheEntryCount() {
        return Stream.of(
                Arguments.of(false, 8), Arguments.of(false, 9), Arguments.of(true, 16), Arguments.of(true, 23));
    }
}
