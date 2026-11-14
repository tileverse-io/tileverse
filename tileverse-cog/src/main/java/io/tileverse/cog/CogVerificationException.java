/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

/**
 * Thrown when a file is not a well-formed Cloud Optimized GeoTIFF: not a TIFF at all, a truncated Image File Directory,
 * or a layout breaking a COG rule.
 */
@SuppressWarnings("serial")
public class CogVerificationException extends RuntimeException {

    /** Why a file failed Cloud Optimized GeoTIFF verification. */
    public enum Reason {

        /** The file is not a TIFF or BigTIFF at all: a bad byte-order mark, magic number, or header. */
        NOT_TIFF,

        /** The file is a stripped TIFF, which must be re-tiled to be served as a COG. */
        STRIPPED,

        /** An IFD table or an out-of-line value array is positioned at or after the first tile's declared offset. */
        METADATA_AFTER_TILE_DATA,

        /** The GDAL ghost area declares {@code KNOWN_INCOMPATIBLE_EDITION=YES}: the layout cannot be relied on. */
        INCOMPATIBLE_EDITION,

        /** The IFD chain is longer than any real pyramid, or loops back on itself. */
        IFD_CHAIN_TOO_LONG,

        /** An IFD lacks the {@code TileOffsets} or {@code TileWidth} tag of a tiled image. */
        NO_TILE_OFFSETS
    }

    private final Reason reason;

    /**
     * A verification failure without a {@link #reason()}.
     *
     * @param message what is wrong with the file
     */
    CogVerificationException(String message) {
        super(message);
        this.reason = null;
    }

    /**
     * A verification failure with a {@link #reason()}.
     *
     * @param reason why verification failed
     * @param message what is wrong with the file
     */
    CogVerificationException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    /**
     * Why verification failed.
     *
     * @return the reason, or null if none was given
     */
    public Reason reason() {
        return reason;
    }
}
