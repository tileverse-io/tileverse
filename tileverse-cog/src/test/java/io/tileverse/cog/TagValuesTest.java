/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.cog.CogImageSummary.TagValues;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Optional;
import java.util.stream.LongStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

class TagValuesTest {

    private static final TiffHeader CLASSIC = new TiffHeader(ByteOrder.LITTLE_ENDIAN, false, 8);

    // the count of a BigTIFF entry is read as a signed long: a corrupt one can be negative
    @ParameterizedTest
    @MethodSource("corruptCounts")
    void aCorruptCountHasNoValues(long count) {
        IfdTable table = tableOf(count, new byte[0]);

        Optional<int[]> values = TagValues.shorts(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC);

        assertThat(values).isEmpty();
    }

    // a value too large to keep is left in the file
    @Test
    void anUnloadedValueHasNoShorts() {
        IfdTable table = tableOf(4, null);

        Optional<int[]> values = TagValues.shorts(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC);

        assertThat(values).isEmpty();
    }

    @Test
    void shortsDecodeTheLoadedValue() {
        IfdTable table = tableOf(4, shortsLittleEndian(1, 2, 3, 4));

        Optional<int[]> values = TagValues.shorts(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC);

        assertThat(values.orElseThrow()).containsExactly(1, 2, 3, 4);
    }

    @Test
    void shortsOfAnotherTypeAreMissing() {
        IfdEntry longs = new IfdEntry(TiffTag.GEO_KEY_DIRECTORY, TiffTag.TYPE_LONG, 4, 1000, new byte[16]);
        IfdTable table = new IfdTable(CLASSIC.firstIfdOffset(), List.of(longs), 0, 0);

        Optional<int[]> values = TagValues.shorts(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC);

        assertThat(values).isEmpty();
    }

    @Test
    void doublesDecodeTheLoadedValue() {
        IfdTable table = pixelScaleOf(3, doublesLittleEndian(10, 20, 0));

        Optional<double[]> values = TagValues.doubles(table, TiffTag.MODEL_PIXEL_SCALE, CLASSIC);

        assertThat(values.orElseThrow()).containsExactly(10, 20, 0);
    }

    @Test
    void doublesOfAnotherTypeAreMissing() {
        IfdTable table = tableOf(3, shortsLittleEndian(10, 20, 0));

        Optional<double[]> values = TagValues.doubles(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC);

        assertThat(values).isEmpty();
    }

    @Test
    void firstDecodesTheLoadedValue() {
        IfdTable table = tableOf(4, shortsLittleEndian(7, 2, 3, 4));

        long first = TagValues.first(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC, 99);

        assertThat(first).isEqualTo(7);
    }

    @Test
    void firstFallsBackWithoutTheTagOrItsValue() {
        IfdTable table = tableOf(4, null);

        assertThat(TagValues.first(table, TiffTag.COMPRESSION, CLASSIC, 99)).isEqualTo(99);
        assertThat(TagValues.first(table, TiffTag.GEO_KEY_DIRECTORY, CLASSIC, 99))
                .isEqualTo(99);
    }

    static LongStream corruptCounts() {
        return LongStream.of(-1, Long.MIN_VALUE, 16_389, Long.MAX_VALUE);
    }

    /** A table of one key directory entry: {@code count} values stored out of line, loaded as {@code value}. */
    private static IfdTable tableOf(long count, byte[] value) {
        IfdEntry entry = new IfdEntry(TiffTag.GEO_KEY_DIRECTORY, TiffTag.TYPE_SHORT, count, 1000, value);
        return new IfdTable(CLASSIC.firstIfdOffset(), List.of(entry), 0, 0);
    }

    /** A table of one pixel scale entry: {@code count} DOUBLE values stored out of line, loaded as {@code value}. */
    private static IfdTable pixelScaleOf(long count, byte[] value) {
        IfdEntry entry = new IfdEntry(TiffTag.MODEL_PIXEL_SCALE, TiffTag.TYPE_DOUBLE, count, 1000, value);
        return new IfdTable(CLASSIC.firstIfdOffset(), List.of(entry), 0, 0);
    }

    private static byte[] shortsLittleEndian(int... values) {
        ByteBuffer buffer = ByteBuffer.allocate(values.length * 2).order(ByteOrder.LITTLE_ENDIAN);
        for (int value : values) {
            buffer.putShort((short) value);
        }
        return buffer.array();
    }

    private static byte[] doublesLittleEndian(double... values) {
        ByteBuffer buffer = ByteBuffer.allocate(values.length * Double.BYTES).order(ByteOrder.LITTLE_ENDIAN);
        for (double value : values) {
            buffer.putDouble(value);
        }
        return buffer.array();
    }
}
