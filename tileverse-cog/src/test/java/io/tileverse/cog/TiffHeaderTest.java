/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.cog.CogVerificationException.Reason;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

@SuppressWarnings("java:S5778") // the lambdas build the arguments of the call under test inline
class TiffHeaderTest {

    @ParameterizedTest
    @MethodSource("flavors")
    void readsHeader(ByteOrder order, boolean bigTiff) {
        byte[] bytes = tiffOf(order, bigTiff);
        TiffHeader header = TiffHeader.read(new ByteArrayRangeReader(bytes));
        assertThat(header.byteOrder()).isEqualTo(order);
        assertThat(header.bigTiff()).isEqualTo(bigTiff);
        assertThat(header.firstIfdOffset()).isEqualTo(bigTiff ? 16 : 8);
    }

    @Test
    void rejectsABadByteOrderMark() {
        byte[] junk = "not a tiff at all".getBytes(StandardCharsets.US_ASCII);
        assertThatThrownBy(() -> TiffHeader.read(new ByteArrayRangeReader(junk)))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("bad byte-order mark");
    }

    @Test
    void rejectsAnUnknownMagicNumber() {
        byte[] file = tiffOf(ByteOrder.LITTLE_ENDIAN, false);
        file[2] = 7;
        file[3] = 0;
        assertThatThrownBy(() -> TiffHeader.read(new ByteArrayRangeReader(file)))
                .isInstanceOf(CogVerificationException.class)
                .hasMessageContaining("unrecognized magic number 7");
    }

    // a TIFF header is 8 bytes long, a BigTIFF header 16
    @ParameterizedTest
    @MethodSource("shortFiles")
    void rejectsAShortHeader(boolean bigTiff, int length) {
        byte[] file = Arrays.copyOf(tiffOf(ByteOrder.LITTLE_ENDIAN, bigTiff), length);

        assertThatThrownBy(() -> TiffHeader.read(new ByteArrayRangeReader(file)))
                .isInstanceOfSatisfying(
                        CogVerificationException.class,
                        rejected -> assertThat(rejected.reason()).isEqualTo(Reason.NOT_TIFF))
                .hasMessage("not a TIFF/BigTIFF: a " + length + "-byte file is shorter than a TIFF header");
    }

    static Stream<Arguments> flavors() {
        return Stream.of(
                Arguments.of(ByteOrder.LITTLE_ENDIAN, false),
                Arguments.of(ByteOrder.BIG_ENDIAN, false),
                Arguments.of(ByteOrder.LITTLE_ENDIAN, true),
                Arguments.of(ByteOrder.BIG_ENDIAN, true));
    }

    static Stream<Arguments> shortFiles() {
        return Stream.of(
                Arguments.of(false, 0), Arguments.of(false, 1), Arguments.of(false, 7), Arguments.of(true, 15));
    }

    private static byte[] tiffOf(ByteOrder order, boolean bigTiff) {
        return (bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order))
                .ifd(TiffTestData.entry(TiffTag.IMAGE_WIDTH, TiffTag.TYPE_LONG, new long[] {512}))
                .build();
    }
}
