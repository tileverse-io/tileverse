/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.nio.ByteBuffer;
import java.nio.DoubleBuffer;
import java.util.Optional;
import java.util.OptionalInt;

/**
 * A summary of the full-resolution image of a Cloud Optimized GeoTIFF, read from its tags.
 *
 * @param bands the samples per pixel
 * @param sampleType the type of one sample, named as GDAL names it: {@code Byte}, {@code UInt16}, {@code Float32}
 * @param compression the TIFF compression code
 * @param geoKeys whether the image has GeoTIFF keys
 * @param epsgCode the EPSG code declared by the GeoTIFF keys, or empty when they define the CRS themselves or name none
 * @param pixelSize the ground size of one pixel, in the units of the CRS, or empty when the image declares neither a
 *     usable pixel scale nor a usable model transformation
 */
public record CogImageSummary(
        int bands,
        String sampleType,
        int compression,
        boolean geoKeys,
        OptionalInt epsgCode,
        Optional<PixelSize> pixelSize) {

    private static final int SIGNED_INTEGER = 2;
    private static final int FLOAT = 3;
    private static final int COMPLEX_INTEGER = 5;
    private static final int COMPLEX_FLOAT = 6;
    private static final int BYTE_BITS = 8;
    private static final int[] TYPE_BITS = {8, 16, 32, 64};

    /**
     * The ModelPixelScale tag holds the X, Y and Z scales. As in GeoTools, a tag of two values or more is read by its
     * first two.
     */
    private static final int MIN_PIXEL_SCALE_LENGTH = 2;

    /** The ModelTransformation tag holds a 4 by 4 matrix, row by row. */
    private static final int MATRIX_LENGTH = 16;

    /** The display name of the compression, or its code when unnamed. */
    public String compressionName() {
        return switch (compression) {
            case 1 -> "None";
            case 5 -> "LZW";
            case 6 -> "OJPEG";
            case 7 -> "JPEG";
            case 8, 32946 -> "Deflate";
            case 32773 -> "PackBits";
            case 34887 -> "LERC";
            case 34925 -> "LZMA";
            case 50000 -> "ZSTD";
            case 50001 -> "WebP";
            case 50002 -> "JPEG XL";
            default -> Integer.toString(compression);
        };
    }

    /**
     * Reads the tags of {@code image}, the IFD of the full-resolution image. BitsPerSample and SampleFormat list one
     * value per band. The first value stands for the whole image, because libtiff rejects bands of differing depths.
     */
    static CogImageSummary of(CogIfd image, TiffHeader header) {
        IfdTable table = image.table();
        int bits = (int) TagValues.first(table, TiffTag.BITS_PER_SAMPLE, header, 1);
        int format = (int) TagValues.first(table, TiffTag.SAMPLE_FORMAT, header, 1);
        int compression = (int) TagValues.first(table, TiffTag.COMPRESSION, header, 1);
        GeoKeys keys = TagValues.shorts(table, TiffTag.GEO_KEY_DIRECTORY, header)
                .map(GeoKeys::parse)
                .orElse(GeoKeys.NONE);
        String sampleType = sampleType(format, bits);
        Optional<PixelSize> pixelSize = pixelSize(table, header);
        return new CogImageSummary(
                image.samplesPerPixel(), sampleType, compression, keys.present(), keys.epsgCode(), pixelSize);
    }

    private static String sampleType(int format, int bits) {
        int depth = typeBits(bits);
        if (format == SIGNED_INTEGER) {
            return "Int" + depth;
        }
        if (format == FLOAT) {
            return "Float" + depth;
        }
        if (format == COMPLEX_INTEGER) {
            return "CInt" + partBits(bits);
        }
        if (format == COMPLEX_FLOAT) {
            return "CFloat" + partBits(bits);
        }
        if (depth == BYTE_BITS) {
            return "Byte";
        }
        return "UInt" + depth;
    }

    /** The depth of one part of a complex sample: TIFF counts the bits of both parts. */
    private static int partBits(int bits) {
        return typeBits(bits / 2);
    }

    /**
     * The depth of the smallest type holding {@code bits}, as GDAL reads 1, 2 and 4 bits as a byte and 12 bits as 16. A
     * depth above 64 stays as it is.
     */
    private static int typeBits(int bits) {
        for (int depth : TYPE_BITS) {
            if (bits <= depth) {
                return depth;
            }
        }
        return bits;
    }

    /**
     * The pixel scale comes first, as in GeoTools, then the model transformation. A source giving a size of zero or a
     * size that is not finite is skipped.
     */
    private static Optional<PixelSize> pixelSize(IfdTable table, TiffHeader header) {
        Optional<PixelSize> scaled = fromPixelScale(table, header);
        return scaled.or(() -> fromTransformation(table, header));
    }

    private static Optional<PixelSize> fromPixelScale(IfdTable table, TiffHeader header) {
        Optional<double[]> values = TagValues.doubles(table, TiffTag.MODEL_PIXEL_SCALE, header);
        Optional<double[]> scale = values.filter(array -> array.length >= MIN_PIXEL_SCALE_LENGTH);
        return scale.flatMap(CogImageSummary::measureScale);
    }

    /** Some tools store the Y scale with its sign: the size is its absolute value. */
    private static Optional<PixelSize> measureScale(double[] scale) {
        double xScale = Math.abs(scale[0]);
        double yScale = Math.abs(scale[1]);
        return PixelSize.ifUsable(xScale, yScale);
    }

    private static Optional<PixelSize> fromTransformation(IfdTable table, TiffHeader header) {
        Optional<double[]> values = TagValues.doubles(table, TiffTag.MODEL_TRANSFORMATION, header);
        Optional<double[]> matrix = values.filter(array -> array.length == MATRIX_LENGTH);
        return matrix.flatMap(CogImageSummary::measureColumns);
    }

    /**
     * Measures the first two columns of the matrix. A column is the ground step of one pixel along an image axis,
     * whatever the rotation: its length is the size of the pixel along that axis.
     */
    private static Optional<PixelSize> measureColumns(double[] matrix) {
        double xStep = Math.hypot(matrix[0], matrix[4]);
        double yStep = Math.hypot(matrix[1], matrix[5]);
        return PixelSize.ifUsable(xStep, yStep);
    }

    /**
     * The ground size of one pixel, in the units of the CRS.
     *
     * @param x the ground length of one step from a column to the next
     * @param y the ground length of one step from a row to the next
     */
    public record PixelSize(double x, double y) {

        /** @throws IllegalArgumentException unless both sizes are finite and above zero */
        public PixelSize {
            if (!isUsable(x) || !isUsable(y)) {
                throw new IllegalArgumentException("pixel sizes must be finite and above zero; got " + x + " by " + y);
            }
        }

        /** The size of {@code x} by {@code y}, or empty unless both are finite and above zero. */
        static Optional<PixelSize> ifUsable(double x, double y) {
            if (isUsable(x) && isUsable(y)) {
                return Optional.of(new PixelSize(x, y));
            }
            return Optional.empty();
        }

        private static boolean isUsable(double size) {
            return Double.isFinite(size) && size > 0;
        }
    }

    /**
     * The coordinate reference system declared by the GeoTIFF keys of an image: the EPSG code of its projected CRS, or
     * of its geographic CRS without a projected one.
     *
     * @param present whether the image has a GeoTIFF key directory
     * @param epsgCode the EPSG code of the CRS, or empty when the keys define the CRS themselves or name none
     */
    record GeoKeys(boolean present, OptionalInt epsgCode) {

        static final GeoKeys NONE = new GeoKeys(false, OptionalInt.empty());

        private static final int GEOGRAPHIC_TYPE = 2048;
        private static final int PROJECTED_TYPE = 3072;

        /** A key with this code leaves the CRS undefined, as if the key were missing. */
        private static final int UNDEFINED = 0;

        /** GeoTIFF reserves the codes below this one. */
        private static final int FIRST_EPSG_CODE = 1024;

        /** Codes from this one up define the CRS in other keys. */
        private static final int USER_DEFINED = 32767;

        private static final int HEADER_LENGTH = 4;
        private static final int KEY_LENGTH = 4;
        private static final int KEY_COUNT_INDEX = 3;

        /**
         * Reads a key directory. A header of four values comes first, the last one being the key count. Four values per
         * key follow: its id, the tag holding its value or 0 for a value held in the entry, its count, and its value.
         *
         * <p>The projected key wins over the geographic one, even when it is user-defined: next to a user-defined
         * projection, the geographic key names its base CRS, not the CRS of the image.
         */
        static GeoKeys parse(int[] directory) {
            OptionalInt projected = inlineValue(directory, PROJECTED_TYPE);
            OptionalInt geographic = inlineValue(directory, GEOGRAPHIC_TYPE);
            OptionalInt declared = isDefined(projected) ? projected : geographic;
            return new GeoKeys(true, epsgOnly(declared));
        }

        private static OptionalInt inlineValue(int[] directory, int keyId) {
            int keyCount = directory.length < HEADER_LENGTH ? 0 : directory[KEY_COUNT_INDEX];
            for (int key = 0; key < keyCount; key++) {
                int offset = HEADER_LENGTH + key * KEY_LENGTH;
                boolean complete = offset + KEY_LENGTH <= directory.length;
                if (complete && directory[offset] == keyId && directory[offset + 1] == 0) {
                    return OptionalInt.of(directory[offset + 3]);
                }
            }
            return OptionalInt.empty();
        }

        private static boolean isDefined(OptionalInt code) {
            return code.isPresent() && code.getAsInt() != UNDEFINED;
        }

        private static OptionalInt epsgOnly(OptionalInt code) {
            boolean epsg = code.isPresent() && code.getAsInt() >= FIRST_EPSG_CODE && code.getAsInt() < USER_DEFINED;
            return epsg ? code : OptionalInt.empty();
        }
    }

    /** Decodes the values loaded into the entries of an {@link IfdTable}. */
    static final class TagValues {

        /** A larger GeoTIFF key directory is corrupt: GDAL writes a few dozen keys at most. */
        private static final int MAX_SHORTS = 4 + 4 * 4096;

        private TagValues() {}

        /**
         * The first element of a SHORT, LONG or LONG8 tag, or {@code defaultValue} without the tag or without its value
         * loaded.
         */
        static long first(IfdTable table, int tag, TiffHeader header, long defaultValue) {
            Optional<IfdEntry> entry = table.entry(tag);
            if (entry.isEmpty() || !entry.get().hasValue()) {
                return defaultValue;
            }
            return entry.get().asLong(0, header.byteOrder());
        }

        /**
         * The values of a DOUBLE tag, of any count. Empty without the tag, without its value loaded, or for another
         * type. Their number comes from the loaded bytes and stays within the size limit of the directory walk.
         */
        static Optional<double[]> doubles(IfdTable table, int tag, TiffHeader header) {
            Optional<IfdEntry> entry = table.entry(tag);
            if (entry.isEmpty() || !entry.get().hasValue() || entry.get().type() != TiffTag.TYPE_DOUBLE) {
                return Optional.empty();
            }
            ByteBuffer bytes = ByteBuffer.wrap(entry.get().value()).order(header.byteOrder());
            DoubleBuffer values = bytes.asDoubleBuffer();
            double[] doubles = new double[values.remaining()];
            values.get(doubles);
            return Optional.of(doubles);
        }

        /**
         * The unsigned values of a SHORT array tag. Empty without the tag, without its value loaded, for another type,
         * or for a corrupt count.
         */
        static Optional<int[]> shorts(IfdTable table, int tag, TiffHeader header) {
            Optional<IfdEntry> entry = table.entry(tag);
            if (entry.isEmpty() || !isShortArray(entry.get())) {
                return Optional.empty();
            }
            IfdEntry found = entry.get();
            int count = Math.toIntExact(found.count());
            ByteBuffer values = ByteBuffer.wrap(found.value()).order(header.byteOrder());
            int[] shorts = new int[count];
            for (int index = 0; index < count; index++) {
                shorts[index] = Short.toUnsignedInt(values.getShort());
            }
            return Optional.of(shorts);
        }

        private static boolean isShortArray(IfdEntry entry) {
            return entry.hasValue() && entry.type() == TiffTag.TYPE_SHORT && !isCorrupt(entry.count());
        }

        /** A BigTIFF count is read as a signed long: a corrupt one can be negative as well as huge. */
        private static boolean isCorrupt(long count) {
            return count < 0 || count > MAX_SHORTS;
        }
    }
}
