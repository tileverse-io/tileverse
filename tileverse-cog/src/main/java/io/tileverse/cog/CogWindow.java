/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.RangeReader;
import java.awt.Rectangle;
import java.awt.image.BufferedImage;
import java.awt.image.Raster;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import javax.imageio.ImageReadParam;
import javax.imageio.ImageReader;
import javax.imageio.spi.IIORegistry;
import javax.imageio.spi.ImageReaderSpi;
import javax.imageio.stream.ImageInputStream;

/**
 * A pixel window of one level of a {@link CogImage}. {@link #read()} decodes its pixels.
 *
 * <p>The window is presented to the decoder as a small TIFF of its own, covering the whole tiles under the window. A
 * caller driving a TIFF {@link javax.imageio.ImageReader} itself gets that TIFF from {@link #openStream()}, and
 * {@link #sourceRegion()} locates the window inside it. The decoder must read BigTIFF. The imageio-ext TIFF reader
 * does, and the TIFF reader of the JDK does not.
 */
public final class CogWindow {

    /**
     * The most tiles of a window fetched in one batch. A batch stays in memory while its window or one of its streams
     * is in use. Larger windows fetch tile by tile to bound that memory.
     */
    private static final int PREFETCH_MAX_TILES = 1024;

    private final SyntheticTiff view;

    /** The pixels of the window in the coordinates of its level, clamped to the level. */
    private final Rectangle pixelBounds;

    private final Rectangle sourceRegion;
    private final RangeReader stack;

    /** The batch holding the window's tiles, shared with the windows built with it, or null to fetch tile by tile. */
    private final TileBatch batch;

    private CogWindow(
            SyntheticTiff view, Rectangle pixelBounds, Rectangle sourceRegion, RangeReader stack, TileBatch batch) {
        this.view = view;
        this.pixelBounds = pixelBounds;
        this.sourceRegion = sourceRegion;
        this.stack = stack;
        this.batch = batch;
    }

    /**
     * The window over {@code requestedPixels} of {@code ifd}, clamped to the image.
     *
     * @throws IllegalArgumentException if the window covers no tile of the image
     */
    static CogWindow of(CogLayout layout, CogIfd ifd, Rectangle requestedPixels, TileIndex index, RangeReader stack) {
        return together(layout, List.of(ifd), requestedPixels, index, stack).get(0);
    }

    /**
     * The windows over {@code requestedPixels} of {@code ifds}, each clamped to its image and built together. They read
     * their tile index in one batch. Their tiles come in one batch too, on the first read of a tile through any of
     * them, except for a window of more than {@value #PREFETCH_MAX_TILES} tiles.
     *
     * @return the windows, in the order of {@code ifds}
     * @throws IllegalArgumentException if a window covers no tile of its image
     */
    static List<CogWindow> together(
            CogLayout layout, List<CogIfd> ifds, Rectangle requestedPixels, TileIndex index, RangeReader stack) {
        List<TileWindow> tileWindows = tileWindowsOf(ifds, requestedPixels);
        List<SyntheticTiff> views = viewsOf(layout, tileWindows, index);
        TileBatch shared = new TileBatch(stack, prefetchedTiles(views));

        List<CogWindow> windows = new ArrayList<>(views.size());
        for (int window = 0; window < views.size(); window++) {
            SyntheticTiff view = views.get(window);
            Rectangle pixelBounds = tileWindows.get(window).pixelBounds();
            Rectangle sourceRegion = relativeTo(pixelBounds, view.sourceBounds());
            TileBatch batch = prefetches(view) ? shared : null;
            windows.add(new CogWindow(view, pixelBounds, sourceRegion, stack, batch));
        }
        return windows;
    }

    private static List<TileWindow> tileWindowsOf(List<CogIfd> ifds, Rectangle requestedPixels) {
        List<TileWindow> tileWindows = new ArrayList<>(ifds.size());
        for (CogIfd ifd : ifds) {
            TileWindow tileWindow = TileWindow.of(ifd, requestedPixels);
            requireOverlap(tileWindow, requestedPixels);
            tileWindows.add(tileWindow);
        }
        return tileWindows;
    }

    /** Names the requested pixels, not the empty rectangle left by clamping them to the level. */
    private static void requireOverlap(TileWindow tileWindow, Rectangle requestedPixels) {
        if (tileWindow.pixelBounds().isEmpty()) {
            CogIfd ifd = tileWindow.ifd();
            throw new IllegalArgumentException("the requested pixels x=" + requestedPixels.x + ",y=" + requestedPixels.y
                    + ",width=" + requestedPixels.width + ",height=" + requestedPixels.height + " miss the level of "
                    + ifd.width() + " x " + ifd.height() + " pixels");
        }
    }

    /** The decode views of the windows, their tile index read in one batch. */
    private static List<SyntheticTiff> viewsOf(
            CogLayout layout, List<TileWindow> tileWindows, TileIndex index) {
        List<TileLocations> located = index.locate(tileWindows);
        List<SyntheticTiff> views = new ArrayList<>(tileWindows.size());
        for (int window = 0; window < tileWindows.size(); window++) {
            views.add(SyntheticTiff.window(layout, tileWindows.get(window), located.get(window)));
        }
        return views;
    }

    /** The tiles of the views fetching theirs in one batch, the views of at most {@value #PREFETCH_MAX_TILES} tiles. */
    private static List<ByteRange> prefetchedTiles(List<SyntheticTiff> views) {
        List<ByteRange> tiles = new ArrayList<>();
        for (SyntheticTiff view : views) {
            if (prefetches(view)) {
                tiles.addAll(view.tileRanges());
            }
        }
        return tiles;
    }

    private static boolean prefetches(SyntheticTiff view) {
        return view.tileRanges().size() <= PREFETCH_MAX_TILES;
    }

    private static Rectangle relativeTo(Rectangle pixels, Rectangle origin) {
        return new Rectangle(pixels.x - origin.x, pixels.y - origin.y, pixels.width, pixels.height);
    }

    /**
     * Decodes the pixels of the window.
     *
     * <p>The raster holds the requested pixels, clamped to the level, with the bands of the image. Its bounds are the
     * place of those pixels in the level: {@code getMinX()} and {@code getMinY()} tell how a request reaching outside
     * the level was clamped. The whole window is decoded into memory.
     *
     * <p>The decoder is a TIFF {@link javax.imageio.ImageReader} registered with {@link javax.imageio.ImageIO} and able
     * to read BigTIFF. The artifact {@code it.geosolutions.imageio-ext:imageio-ext-tiff} provides one. The TIFF reader
     * of the JDK reads classic TIFF only. Each call decodes through a stream of its own, and concurrent calls are safe.
     *
     * <p>Nothing is fetched for a tile without data, as left out by GDAL with {@code SPARSE_OK=TRUE}. The decoder fills
     * its pixels: the imageio-ext reader writes the nodata value declared by the file, or zeros when the file declares
     * none. In an image of several bands interleaved by pixel, imageio-ext 2.1.4 writes a nodata value other than zero
     * to part of the samples only, and the others read as zeros.
     *
     * @return the pixels of the window, positioned in the pixel coordinates of the level
     * @throws IllegalStateException if no registered TIFF reader accepts the window
     * @throws io.tileverse.storage.StorageException if the tiles cannot be fetched
     * @throws IOException if the file ends inside a tile, or the reader cannot decode the tiles, as with a compression
     *     unknown to it
     */
    public Raster read() throws IOException {
        try (ImageInputStream stream = openStream()) {
            Raster decoded = WindowDecoder.decode(stream, sourceRegion);
            return decoded.createTranslatedChild(pixelBounds.x, pixelBounds.y);
        }
    }

    /**
     * The requested pixels inside the TIFF read from {@link #openStream()}, for
     * {@link javax.imageio.ImageReadParam#setSourceRegion}.
     *
     * @return the window's pixels, relative to the origin of the TIFF
     */
    public Rectangle sourceRegion() {
        return new Rectangle(sourceRegion);
    }

    /**
     * The file byte ranges of the tiles under the window, without the tiles holding no data.
     *
     * @return the tile byte ranges
     */
    public List<ByteRange> tileRanges() {
        return view.tileRanges();
    }

    /**
     * Opens the window as a TIFF stream. The first read of a tile fetches the window's tiles in one batch, along with
     * the tiles of the windows built with it, such as the window of its mask. The window keeps them in memory for its
     * later reads and streams. A window of more than {@value #PREFETCH_MAX_TILES} tiles fetches tile by tile instead.
     *
     * <p>Each call opens a new stream, for one decode by the caller's own TIFF reader. Closing it leaves the
     * {@link CogImage} open.
     *
     * @return the stream
     */
    public ImageInputStream openStream() {
        if (batch == null) {
            return new PrefixedImageInputStream(view.prefix(), stack);
        }
        return new PrefixedImageInputStream(view.prefix(), stack, view.tileRanges(), batch);
    }

    /**
     * Decodes the TIFF stream of a {@link CogWindow} with a TIFF {@link ImageReader} registered with
     * {@link javax.imageio.ImageIO}.
     *
     * <p>The stream is a BigTIFF. The TIFF reader of the JDK refuses it and the imageio-ext reader accepts it. The
     * reader is looked up at run time, and this module compiles against {@code javax.imageio} alone. An application
     * brings the imageio-ext version of its choice, or another reader able to read BigTIFF.
     */
    static final class WindowDecoder {

        /** The package of the imageio-ext TIFF reader, the decoder used by the tests of this module. */
        private static final String IMAGEIO_EXT_TIFF_PACKAGE = "it.geosolutions.imageioimpl.plugins.tiff.";

        private static final String NO_READER =
                "no registered TIFF reader accepts the BigTIFF stream of a window, and the TIFF reader of the JDK"
                        + " reads classic TIFF only: add it.geosolutions.imageio-ext:imageio-ext-tiff to the classpath,"
                        + " from the repository https://repo.osgeo.org/repository/release/";

        private WindowDecoder() {}

        /**
         * Decodes {@code sourceRegion} of the first image of {@code stream}.
         *
         * @param stream the TIFF stream of a window
         * @param sourceRegion the pixels to decode, relative to the origin of the TIFF
         * @return the decoded pixels, with their origin at (0, 0)
         * @throws IllegalStateException if no registered reader accepts the stream
         * @throws IOException if the reader cannot decode the stream
         */
        static Raster decode(ImageInputStream stream, Rectangle sourceRegion) throws IOException {
            ImageReaderSpi provider = providerFor(tiffProvidersAccepting(stream));
            ImageReader reader = provider.createReaderInstance();
            try {
                reader.setInput(stream);
                ImageReadParam param = reader.getDefaultReadParam();
                param.setSourceRegion(sourceRegion);
                // Not readRaster: it skips the color conversion of a JPEG image, and the imageio-ext reader lacks it.
                BufferedImage image = reader.read(0, param);
                return image.getRaster();
            } finally {
                reader.dispose();
            }
        }

        /**
         * The registered providers of TIFF readers accepting {@code stream}. Asking a provider creates no reader, and
         * leaves the stream at its position.
         *
         * @param stream the TIFF stream of a window
         * @return the providers, in the order of the registry
         * @throws IOException if the stream cannot be marked or reset
         */
        static List<ImageReaderSpi> tiffProvidersAccepting(ImageInputStream stream) throws IOException {
            Iterator<ImageReaderSpi> registered =
                    IIORegistry.getDefaultInstance().getServiceProviders(ImageReaderSpi.class, true);
            List<ImageReaderSpi> accepting = new ArrayList<>();
            while (registered.hasNext()) {
                ImageReaderSpi provider = registered.next();
                if (readsTiff(provider) && accepts(provider, stream)) {
                    accepting.add(provider);
                }
            }
            return accepting;
        }

        private static boolean readsTiff(ImageReaderSpi provider) {
            String[] formatNames = provider.getFormatNames();
            return formatNames != null && Arrays.stream(formatNames).anyMatch("tiff"::equalsIgnoreCase);
        }

        /** A provider failing to probe the stream does not accept it, as {@code ImageIO} decides. */
        private static boolean accepts(ImageReaderSpi provider, ImageInputStream stream) throws IOException {
            stream.mark();
            try {
                return provider.canDecodeInput(stream);
            } catch (IOException probeFailure) {
                return false;
            } finally {
                stream.reset();
            }
        }

        /**
         * The provider to create the reader with: the imageio-ext one if it is among {@code candidates}, otherwise the
         * first.
         *
         * @param candidates the providers of TIFF readers accepting the stream
         * @return the chosen provider
         * @throws IllegalStateException if there is no candidate
         */
        static ImageReaderSpi providerFor(List<ImageReaderSpi> candidates) {
            if (candidates.isEmpty()) {
                throw new IllegalStateException(NO_READER);
            }
            return candidates.stream().filter(WindowDecoder::isImageioExt).findFirst().orElse(candidates.get(0));
        }

        private static boolean isImageioExt(ImageReaderSpi provider) {
            String className = provider.getClass().getName();
            return className.startsWith(IMAGEIO_EXT_TIFF_PACKAGE);
        }
    }
}
