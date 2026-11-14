/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.within;

import io.tileverse.cog.CogImageSummary.PixelSize;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.stream.DoubleStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class CogImageSummaryTest {

    private static final long[] GEO_KEYS = {1, 1, 0, 2, 2048, 0, 1, 4326, 3072, 0, 1, 32633};

    // three values of a SHORT tag lie out of line in a classic TIFF and inline in a BigTIFF
    @ParameterizedTest
    @MethodSource("flavors")
    void readsEachFlavor(ByteOrder order, boolean bigTiff) {
        TiffTestData file = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);

        CogImageSummary summary = summaryOf(
                file,
                shorts(TiffTag.BITS_PER_SAMPLE, 32, 32, 32),
                shorts(TiffTag.SAMPLES_PER_PIXEL, 3),
                shorts(TiffTag.COMPRESSION, 50000),
                shorts(TiffTag.SAMPLE_FORMAT, 3, 3, 3),
                shorts(TiffTag.GEO_KEY_DIRECTORY, GEO_KEYS));

        assertThat(summary)
                .isEqualTo(new CogImageSummary(3, "Float32", 50000, true, OptionalInt.of(32633), Optional.empty()));
    }

    @ParameterizedTest
    @MethodSource("flavors")
    void defaultsWithoutTags(ByteOrder order, boolean bigTiff) {
        TiffTestData file = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);

        CogImageSummary summary = summaryOf(file, shorts(TiffTag.BITS_PER_SAMPLE, 16));

        assertThat(summary)
                .isEqualTo(new CogImageSummary(1, "UInt16", 1, false, OptionalInt.empty(), Optional.empty()));
    }

    // a directory of only its header fits the value slot of a BigTIFF entry
    @ParameterizedTest
    @MethodSource("flavors")
    void anEmptyDirectoryHasNoCode(ByteOrder order, boolean bigTiff) {
        TiffTestData file = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);

        CogImageSummary summary = summaryOf(file, shorts(TiffTag.GEO_KEY_DIRECTORY, 1, 1, 0, 0));

        assertThat(summary.geoKeys()).isTrue();
        assertThat(summary.epsgCode()).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("sampleTypes")
    void namesTheSampleType(int format, int bits, String name) {
        TiffTestData file = TiffTestData.classic(ByteOrder.LITTLE_ENDIAN);

        CogImageSummary summary =
                summaryOf(file, shorts(TiffTag.BITS_PER_SAMPLE, bits), shorts(TiffTag.SAMPLE_FORMAT, format));

        assertThat(summary.sampleType()).isEqualTo(name);
    }

    @ParameterizedTest
    @MethodSource("compressionCodes")
    void namesTheCompressionCode(int code, String name) {
        CogImageSummary summary = new CogImageSummary(1, "Byte", code, false, OptionalInt.empty(), Optional.empty());

        assertThat(summary.compressionName()).isEqualTo(name);
    }

    // three doubles lie out of line in a classic TIFF and in a BigTIFF
    @ParameterizedTest
    @MethodSource("flavors")
    void readsThePixelScale(ByteOrder order, boolean bigTiff) {
        TiffTestData file = bigTiff ? TiffTestData.bigTiff(order) : TiffTestData.classic(order);

        CogImageSummary summary = summaryOf(file, doubles(TiffTag.MODEL_PIXEL_SCALE, 10, 20, 0));

        assertThat(summary.pixelSize()).contains(new PixelSize(10, 20));
    }

    // some tools store the row step with its sign
    @Test
    void aNegativeScaleIsASize() {
        CogImageSummary summary = summaryOf(little(), doubles(TiffTag.MODEL_PIXEL_SCALE, 10, -20, 0));

        assertThat(summary.pixelSize()).contains(new PixelSize(10, 20));
    }

    // GeoTools reads a pixel scale of two values as well
    @Test
    void readsAScaleOfTwoValues() {
        CogImageSummary summary = summaryOf(little(), doubles(TiffTag.MODEL_PIXEL_SCALE, 10, 10));

        assertThat(summary.pixelSize()).contains(new PixelSize(10, 10));
    }

    @ParameterizedTest
    @MethodSource("transformations")
    void measuresTheTransformation(double[] matrix, double x, double y) {
        CogImageSummary summary = summaryOf(little(), doubles(TiffTag.MODEL_TRANSFORMATION, matrix));

        PixelSize size = summary.pixelSize().orElseThrow();
        assertThat(size.x()).isCloseTo(x, within(1e-9));
        assertThat(size.y()).isCloseTo(y, within(1e-9));
    }

    @Test
    void thePixelScaleWins() {
        double[] thirty = {30, 0, 0, 500000, 0, -30, 0, 6000000, 0, 0, 0, 0, 0, 0, 0, 1};

        CogImageSummary summary = summaryOf(
                little(), doubles(TiffTag.MODEL_PIXEL_SCALE, 10, 10, 0), doubles(TiffTag.MODEL_TRANSFORMATION, thirty));

        assertThat(summary.pixelSize()).contains(new PixelSize(10, 10));
    }

    @ParameterizedTest
    @MethodSource("unusableScales")
    void anUnusableScaleIsMissing(TiffTestData.Entry scale) {
        assertThat(summaryOf(little(), scale).pixelSize()).isEmpty();
    }

    @ParameterizedTest
    @MethodSource("unusableTransformations")
    void anUnusableTransformationIsMissing(TiffTestData.Entry matrix) {
        assertThat(summaryOf(little(), matrix).pixelSize()).isEmpty();
    }

    // a pixel scale of zeros counts as missing
    @Test
    void fallsBackToTheTransformation() {
        double[] thirty = {30, 0, 0, 500000, 0, -30, 0, 6000000, 0, 0, 0, 0, 0, 0, 0, 1};

        CogImageSummary summary = summaryOf(
                little(), doubles(TiffTag.MODEL_PIXEL_SCALE, 0, 0, 0), doubles(TiffTag.MODEL_TRANSFORMATION, thirty));

        assertThat(summary.pixelSize()).contains(new PixelSize(30, 30));
    }

    @ParameterizedTest
    @MethodSource("unusableSizes")
    void rejectsAnUnusablePixelSize(double x, double y) {
        assertThatIllegalArgumentException().isThrownBy(() -> new PixelSize(x, y));
    }

    static Stream<Arguments> flavors() {
        return Stream.of(
                Arguments.of(ByteOrder.LITTLE_ENDIAN, false),
                Arguments.of(ByteOrder.BIG_ENDIAN, false),
                Arguments.of(ByteOrder.LITTLE_ENDIAN, true),
                Arguments.of(ByteOrder.BIG_ENDIAN, true));
    }

    static Stream<Arguments> sampleTypes() {
        return Stream.of(
                Arguments.of(1, 8, "Byte"),
                Arguments.of(1, 16, "UInt16"),
                Arguments.of(1, 32, "UInt32"),
                Arguments.of(2, 8, "Int8"),
                Arguments.of(2, 16, "Int16"),
                Arguments.of(3, 32, "Float32"),
                Arguments.of(3, 64, "Float64"),
                // TIFF counts the bits of both parts of a complex sample
                Arguments.of(5, 32, "CInt16"),
                Arguments.of(5, 64, "CInt32"),
                Arguments.of(6, 64, "CFloat32"),
                Arguments.of(6, 128, "CFloat64"),
                // GDAL reads a sample of an odd depth in the next whole type
                Arguments.of(1, 1, "Byte"),
                Arguments.of(1, 2, "Byte"),
                Arguments.of(1, 4, "Byte"),
                Arguments.of(1, 12, "UInt16"),
                Arguments.of(1, 24, "UInt32"));
    }

    static Stream<Arguments> compressionCodes() {
        return Stream.of(
                Arguments.of(1, "None"),
                Arguments.of(5, "LZW"),
                Arguments.of(6, "OJPEG"),
                Arguments.of(7, "JPEG"),
                Arguments.of(8, "Deflate"),
                Arguments.of(32946, "Deflate"),
                Arguments.of(32773, "PackBits"),
                Arguments.of(34887, "LERC"),
                Arguments.of(34925, "LZMA"),
                Arguments.of(50000, "ZSTD"),
                Arguments.of(50001, "WebP"),
                Arguments.of(50002, "JPEG XL"),
                Arguments.of(65000, "65000"));
    }

    static Stream<Arguments> transformations() {
        double cos = 10 * Math.cos(Math.toRadians(30));
        return Stream.of(
                // north up, 10 by 20
                Arguments.of(new double[] {10, 0, 0, 500000, 0, -20, 0, 6000000, 0, 0, 0, 0, 0, 0, 0, 1}, 10, 20),
                // a quarter turn swaps the CRS axes, not the sizes
                Arguments.of(new double[] {0, -20, 0, 500000, 10, 0, 0, 6000000, 0, 0, 0, 0, 0, 0, 0, 1}, 10, 20),
                // square pixels of 10 turned by 30 degrees
                Arguments.of(new double[] {cos, -5, 0, 500000, 5, cos, 0, 6000000, 0, 0, 0, 0, 0, 0, 0, 1}, 10, 10));
    }

    static Stream<TiffTestData.Entry> unusableScales() {
        return Stream.of(
                doubles(TiffTag.MODEL_PIXEL_SCALE, 10),
                shorts(TiffTag.MODEL_PIXEL_SCALE, 10, 10, 0),
                doubles(TiffTag.MODEL_PIXEL_SCALE, 0, 10, 0),
                doubles(TiffTag.MODEL_PIXEL_SCALE, 10, Double.NaN, 0),
                doubles(TiffTag.MODEL_PIXEL_SCALE, Double.POSITIVE_INFINITY, 10, 0));
    }

    static Stream<TiffTestData.Entry> unusableTransformations() {
        double[] zeros = new double[16];
        double[] northUpWithNaN = {Double.NaN, 0, 0, 500000, 0, -20, 0, 6000000, 0, 0, 0, 0, 0, 0, 0, 1};
        double[] fifteenValues = {10, 0, 0, 500000, 0, -20, 0, 6000000, 0, 0, 0, 0, 0, 0, 0};
        return Stream.of(
                doubles(TiffTag.MODEL_TRANSFORMATION, zeros),
                doubles(TiffTag.MODEL_TRANSFORMATION, northUpWithNaN),
                doubles(TiffTag.MODEL_TRANSFORMATION, fifteenValues),
                shorts(TiffTag.MODEL_TRANSFORMATION, 10, 0, 0, 5000, 0, 20, 0, 6000, 0, 0, 0, 0, 0, 0, 0, 1));
    }

    static Stream<Arguments> unusableSizes() {
        return Stream.of(
                Arguments.of(0, 10),
                Arguments.of(10, 0),
                Arguments.of(-10, 10),
                Arguments.of(Double.NaN, 10),
                Arguments.of(10, Double.POSITIVE_INFINITY));
    }

    private static TiffTestData little() {
        return TiffTestData.classic(ByteOrder.LITTLE_ENDIAN);
    }

    private static CogImageSummary summaryOf(TiffTestData file, TiffTestData.Entry... tags) {
        file.ifd(withTilingTags(tags));
        TiffDecoding.Opened opened = TiffDecoding.open(file.build());
        return CogImageSummary.of(opened.fullResolutionIfd(), opened.layout().header());
    }

    /** The tags a level needs to pass the layout verification, followed by {@code tags}. */
    private static TiffTestData.Entry[] withTilingTags(TiffTestData.Entry... tags) {
        List<TiffTestData.Entry> entries = new ArrayList<>();
        entries.add(longs(TiffTag.IMAGE_WIDTH, 256));
        entries.add(longs(TiffTag.IMAGE_LENGTH, 256));
        entries.add(longs(TiffTag.TILE_WIDTH, 256));
        entries.add(longs(TiffTag.TILE_LENGTH, 256));
        entries.add(longs(TiffTag.TILE_OFFSETS, 9000));
        entries.add(longs(TiffTag.TILE_BYTE_COUNTS, 1024));
        entries.addAll(List.of(tags));
        return entries.toArray(TiffTestData.Entry[]::new);
    }

    private static TiffTestData.Entry shorts(int tag, long... values) {
        return TiffTestData.entry(tag, TiffTag.TYPE_SHORT, values);
    }

    private static TiffTestData.Entry longs(int tag, long... values) {
        return TiffTestData.entry(tag, TiffTag.TYPE_LONG, values);
    }

    private static TiffTestData.Entry doubles(int tag, double... values) {
        long[] bits =
                DoubleStream.of(values).mapToLong(Double::doubleToRawLongBits).toArray();
        return TiffTestData.entry(tag, TiffTag.TYPE_DOUBLE, bits);
    }
}
