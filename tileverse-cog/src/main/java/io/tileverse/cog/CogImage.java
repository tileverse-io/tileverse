/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static java.util.Objects.requireNonNull;

import io.tileverse.storage.RangeReader;
import io.tileverse.storage.Storage;
import io.tileverse.storage.StorageConfig;
import io.tileverse.storage.StorageFactory;
import java.awt.Rectangle;
import java.io.Closeable;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import javax.imageio.stream.ImageInputStream;

/**
 * A Cloud Optimized GeoTIFF opened for reading pixel windows of its resolution levels.
 *
 * <p>Opening a file verifies its layout and reads its directories, not its tiles. A {@link #window window} then
 * presents the pixels of one level as a small TIFF of its own and fetches only the tiles under them.
 * {@link CogWindow#read()} decodes that TIFF with a TIFF {@link javax.imageio.ImageReader} able to read BigTIFF, such
 * as the imageio-ext one. {@link CogWindow#openStream()} hands it to a caller with a decoder of its own.
 *
 * <p>The directories read at open stay in the {@link CogCaches shared metadata caches}, with their tag values and under
 * the identity of the object. The chunks of the tile index read for the windows stay there too. When this process opens
 * the same object again, it reads nothing from it until it reads tiles, and it locates the tiles of the rows read
 * before from memory. The storage caches the byte ranges of the tiles when its {@code storage.caching.enabled}
 * parameter is on.
 *
 * <p>An image is safe for concurrent windows, and each stream serves one decode. To read the files of a directory or a
 * glob, list them with a {@link io.tileverse.cog.collection.CogCollection} and open its items by their reader.
 */
public final class CogImage implements Closeable {

    private static final String PIXELS_REQUIRED = "pixels cannot be null";

    private final CogStack stack;
    private final CogLayout layout;
    private final TileIndex tileIndex;
    private final List<Level> levels;

    /** Read on the first request: browsing asks for it, reading pixels does not. */
    private volatile CogImageSummary summary;

    private volatile boolean closed;

    private CogImage(CogStack stack, CogLayout layout, TileIndex tileIndex) {
        this.stack = stack;
        this.layout = layout;
        this.tileIndex = tileIndex;
        this.levels = levelsOf(layout);
    }

    /**
     * Opens the COG object at {@code uri}, with the storage rooted at the object's parent.
     *
     * <p>The object is opened from its {@link Storage#stat(String) stat} entry, at the cost of one metadata request.
     * The entry gives the reader the version of the object, and the caches use that version to keep the directories of
     * a replaced object apart. If the stat finds no entry or fails, the object opens without a version.
     *
     * @param uri the object location: an absolute URI such as {@code s3://...} or {@code https://...}, or a filesystem
     *     path
     * @param storageParams the {@code storage.*} connection parameters
     * @return the opened image, owned by the caller
     * @throws IllegalArgumentException if {@code uri} does not resolve to an openable location
     * @throws CogVerificationException if the object is not a well-formed Cloud Optimized GeoTIFF
     * @throws io.tileverse.storage.StorageException if the object cannot be read
     */
    public static CogImage open(String uri, Properties storageParams) {
        requireNonNull(uri, "uri cannot be null");
        requireNonNull(storageParams, "storageParams cannot be null");
        return over(CogStack.open(uri, storageParams));
    }

    /**
     * Opens the COG read by {@code source}. The image takes ownership of {@code source}: closing the image, or a
     * failure to open it, closes {@code source}.
     *
     * @param source the reader of the COG object
     * @return the opened image, owned by the caller
     * @throws CogVerificationException if the object is not a well-formed Cloud Optimized GeoTIFF
     * @throws io.tileverse.storage.StorageException if the object cannot be read
     */
    public static CogImage open(RangeReader source) {
        requireNonNull(source, "source cannot be null");
        return over(CogStack.over(source));
    }

    /**
     * Opens the image over {@code stack}, closing the stack if the verification fails. The layout comes from the cache
     * when the object was walked before. Otherwise a walk reads the first blocks of the file. The chunks of the tile
     * index lying in those blocks are decoded right away, and the first window then reads only its tiles.
     */
    @SuppressWarnings("java:S2259") // the loader of the layout never returns null
    private static CogImage over(CogStack stack) {
        try {
            RangeReader reader = stack.reader();
            SourceIdentity identity = SourceIdentity.of(reader);
            HeaderBlocks walked = new HeaderBlocks(reader);
            CogLayout layout = CogCaches.layouts().get(identity, source -> CogLayout.open(walked));
            TileIndex tileIndex = new TileIndex(reader, layout.header(), CogCaches.tileIndexOf(identity));
            tileIndex.seed(layout, walked);
            return new CogImage(stack, layout, tileIndex);
        } catch (RuntimeException e) {
            closeQuietly(stack, e);
            throw e;
        }
    }

    /**
     * The resolution levels, largest first: index 0 is the full-resolution image, and each next one a coarser overview.
     *
     * @return the resolution levels
     */
    public List<Level> levels() {
        return levels;
    }

    /**
     * Describes the full-resolution image: its bands, sample type, compression, the EPSG code declared by its GeoTIFF
     * keys, and its pixel size. The first call decodes them from the tag values loaded when the image opened, and later
     * calls return the same summary. No call reads from storage.
     *
     * <p>Decoding the tags can fail. A {@link RuntimeException} thrown by the first call, other than the
     * {@link IllegalStateException} of a closed image, means that the file is unreadable.
     *
     * @return the summary
     * @throws IllegalStateException if the image is closed
     */
    public CogImageSummary summary() {
        requireOpen();
        CogImageSummary read = summary;
        if (read == null) {
            read = CogImageSummary.of(layout.ifds().get(0), layout.header());
            summary = read;
        }
        return read;
    }

    /**
     * The window over {@code pixels} of a resolution level, clamped to the level.
     *
     * @param level the level index into {@link #levels()}
     * @param pixels the requested pixels, in the level's pixel coordinates
     * @return the window
     * @throws IndexOutOfBoundsException if there is no such level
     * @throws IllegalArgumentException if {@code pixels} misses the level, or covers a tile without data of an image
     *     compressed with a codec other than Deflate, ZSTD or PackBits
     * @throws IllegalStateException if the image is closed
     */
    public CogWindow window(int level, Rectangle pixels) {
        requireNonNull(pixels, PIXELS_REQUIRED);
        requireOpen();
        return windowOf(imageIfd(level), pixels);
    }

    /**
     * The window over {@code pixels} of a resolution level, clamped to the level, and the same window of the level's
     * transparency mask. The two windows read their tile index together. The first read of a tile through either of
     * them fetches the tiles of both, in one batch.
     *
     * @param level the level index into {@link #levels()}
     * @param pixels the requested pixels, in the level's pixel coordinates
     * @return the windows, without a mask window if the level has no mask
     * @throws IndexOutOfBoundsException if there is no such level
     * @throws IllegalArgumentException if {@code pixels} misses the level, or covers a tile without data of an image
     *     compressed with a codec other than Deflate, ZSTD or PackBits
     * @throws IllegalStateException if the image is closed
     */
    public WindowAndMask windowAndMask(int level, Rectangle pixels) {
        requireNonNull(pixels, PIXELS_REQUIRED);
        requireOpen();
        CogIfd imageIfd = imageIfd(level);
        Optional<CogIfd> maskIfd = layout.maskOf(imageIfd);
        if (maskIfd.isEmpty()) {
            return new WindowAndMask(windowOf(imageIfd, pixels), null);
        }
        List<CogIfd> ifds = List.of(imageIfd, maskIfd.get());
        List<CogWindow> windows = CogWindow.together(layout, ifds, pixels, tileIndex, stack.reader());
        return new WindowAndMask(windows.get(0), windows.get(1));
    }

    /**
     * Opens a TIFF stream with the tags of the full-resolution image and none of its pixels, for a TIFF
     * {@link javax.imageio.ImageReader} to read the image metadata, such as the georeferencing, and the image layout.
     * Decoding pixels from it is not supported.
     *
     * @return the stream, for one read
     * @throws IllegalStateException if the image is closed
     */
    public ImageInputStream openMetadataStream() {
        requireOpen();
        SyntheticTiff view = SyntheticTiff.metadataView(layout, layout.ifds().get(0));
        return new PrefixedImageInputStream(view.prefix(), stack.reader());
    }

    /**
     * Releases the storage read by the image. Streams opened before can no longer read. Safe to call more than once.
     *
     * @throws IOException if releasing the storage fails
     */
    @Override
    public void close() throws IOException {
        closed = true;
        stack.close();
    }

    private CogIfd imageIfd(int level) {
        Objects.checkIndex(level, levels.size());
        return layout.ifds().get(level);
    }

    private CogWindow windowOf(CogIfd ifd, Rectangle pixels) {
        return CogWindow.of(layout, ifd, pixels, tileIndex, stack.reader());
    }

    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("the Cloud Optimized GeoTIFF is closed");
        }
    }

    private static List<Level> levelsOf(CogLayout layout) {
        List<CogIfd> ifds = layout.ifds();
        List<Level> levels = new ArrayList<>(ifds.size());
        for (int index = 0; index < ifds.size(); index++) {
            CogIfd ifd = ifds.get(index);
            boolean hasMask = layout.maskOf(ifd).isPresent();
            levels.add(new Level(index, ifd.width(), ifd.height(), ifd.tileWidth(), ifd.tileHeight(), hasMask));
        }
        return List.copyOf(levels);
    }

    /** Closes {@code stack}, adding a failure as suppressed to {@code primaryFailure} instead of masking it. */
    private static void closeQuietly(CogStack stack, RuntimeException primaryFailure) {
        try {
            stack.close();
        } catch (IOException | RuntimeException closeFailure) {
            primaryFailure.addSuppressed(closeFailure);
        }
    }

    /**
     * One resolution level of a {@link CogImage}: the full-resolution image or one of its overviews.
     *
     * @param index the level's position in {@link CogImage#levels()}, 0 being the full-resolution image
     * @param width the level width in pixels
     * @param height the level height in pixels
     * @param tileWidth the tile width in pixels
     * @param tileHeight the tile height in pixels
     * @param hasMask whether the file has a transparency mask for this level, read with {@link CogImage#windowAndMask}
     */
    public record Level(int index, long width, long height, long tileWidth, long tileHeight, boolean hasMask) {}

    /**
     * A window of one level of a {@link CogImage} and the same window of the level's transparency mask, built together
     * by {@link CogImage#windowAndMask}.
     */
    public static final class WindowAndMask {

        private final CogWindow pixels;

        /** Null when the level has no mask. */
        private final CogWindow mask;

        WindowAndMask(CogWindow pixels, CogWindow mask) {
            this.pixels = requireNonNull(pixels, PIXELS_REQUIRED);
            this.mask = mask;
        }

        /**
         * The window of the level's pixels.
         *
         * @return the pixels window
         */
        public CogWindow pixels() {
            return pixels;
        }

        /**
         * The window of the level's transparency mask, covering the same pixels as {@link #pixels()}.
         *
         * @return the mask window, or empty if the level has no mask
         */
        public Optional<CogWindow> mask() {
            return Optional.ofNullable(mask);
        }
    }

    /**
     * The reader of a COG object, with the storage that opened it.
     *
     * <p>The stack adds no cache of its own. The storage caches the byte ranges of the tiles when the
     * {@code storage.caching.enabled} parameter is on, as tileverse applies it to the readers of a {@link Storage}. The
     * directories and the tile index of the file live in the {@link CogCaches shared metadata caches}, whatever the
     * setting.
     *
     * @param reader the reader of the object, as opened by the storage
     * @param storage the storage that opened the reader, released by {@link #close()}, or null for a stack built
     *     {@link #over(RangeReader) over a caller's reader}
     */
    record CogStack(RangeReader reader, Storage storage) implements Closeable {

        /**
         * Opens the stack for the COG object at {@code uri}, with the storage rooted at the object's parent.
         *
         * @param uri the object location: an absolute URI such as {@code s3://...} or {@code https://...}, or a
         *     filesystem path
         * @param storageParams the {@code storage.*} connection parameters
         * @return the opened stack, owned by the caller
         * @throws IllegalArgumentException if {@code uri} is not a valid URI or does not resolve to an openable
         *     location
         */
        public static CogStack open(String uri, Properties storageParams) {
            URI objectUri = StorageConfig.convertToURI(uri);
            URI container = objectUri.resolve(".");
            Storage storage = StorageFactory.open(container, storageParams);
            return openReader(storage, objectUri);
        }

        /**
         * Builds the stack over a reader opened by the caller, with no {@link Storage} to release. Closing the stack
         * closes {@code reader}.
         *
         * @param reader the reader of the COG object
         * @return the stack, owned by the caller
         */
        static CogStack over(RangeReader reader) {
            return new CogStack(reader, null);
        }

        /**
         * Opens the reader of the object over {@code storage}, from its stat entry: the entry gives the reader the
         * version of the object. If the open fails, it closes {@code storage}: the caller has no handle left to release
         * it.
         */
        private static CogStack openReader(Storage storage, URI objectUri) {
            try {
                String key = storage.relativizeToKey(objectUri);
                RangeReader reader = storage.openVersionedRangeReader(key);
                return new CogStack(reader, storage);
            } catch (RuntimeException e) {
                closeQuietly(storage, e);
                throw e;
            }
        }

        /**
         * Closes {@code closeable}, adding a failure as suppressed to {@code primaryFailure} instead of masking it.
         * Unchecked close failures are caught too, since they would mask it just the same.
         */
        private static void closeQuietly(Closeable closeable, RuntimeException primaryFailure) {
            try {
                closeable.close();
            } catch (Exception closeFailure) {
                primaryFailure.addSuppressed(closeFailure);
            }
        }

        /**
         * Closes the reader, then {@code storage} when there is one, even if the first close fails. Safe to call more
         * than once.
         *
         * @throws IOException if closing the reader or the storage fails
         */
        @Override
        public void close() throws IOException {
            try {
                reader.close();
            } finally {
                closeStorage();
            }
        }

        private void closeStorage() throws IOException {
            if (storage != null) {
                storage.close();
            }
        }
    }
}
