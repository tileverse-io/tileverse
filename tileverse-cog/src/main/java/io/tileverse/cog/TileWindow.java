/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import java.awt.Rectangle;
import java.util.ArrayList;
import java.util.List;

/**
 * The block of tiles covering a pixel window of one IFD.
 *
 * @param ifd the IFD of the window
 * @param minTileX the lowest covered tile column
 * @param minTileY the lowest covered tile row
 * @param maxTileX the highest covered tile column
 * @param maxTileY the highest covered tile row
 * @param pixelBounds the requested pixels, clamped to the image
 */
record TileWindow(CogIfd ifd, int minTileX, int minTileY, int maxTileX, int maxTileY, Rectangle pixelBounds) {

    /**
     * The tile window covering {@code requestedPixels}, clamped to the image.
     *
     * @param ifd the IFD to compute the window against
     * @param requestedPixels the requested pixels, in image coordinates
     * @return the window, empty with no tile indices if the request misses the image
     */
    public static TileWindow of(CogIfd ifd, Rectangle requestedPixels) {
        Rectangle clamped = clampToImageBounds(ifd, requestedPixels);
        if (clamped.isEmpty()) {
            return new TileWindow(ifd, 0, 0, -1, -1, clamped);
        }

        long tileWidth = ifd.tileWidth();
        long tileHeight = ifd.tileHeight();
        int minTileX = (int) (clamped.x / tileWidth);
        int minTileY = (int) (clamped.y / tileHeight);
        int maxTileX = (int) ((clamped.x + clamped.width - 1) / tileWidth);
        int maxTileY = (int) ((clamped.y + clamped.height - 1) / tileHeight);

        return new TileWindow(ifd, minTileX, minTileY, maxTileX, maxTileY, clamped);
    }

    /**
     * The covered tile indices in row-major order. With {@code PlanarConfiguration} 2 the block repeats once per sample
     * plane, in plane order.
     *
     * @return the covered tile indices
     */
    public List<Long> tileIndices() {
        long tilesAcross = tilesAcross();
        long tilesPerPlane = tilesAcross * tilesDown();
        int planeCount = ifd.planarConfiguration() == 2 ? ifd.samplesPerPixel() : 1;

        List<Long> indices = new ArrayList<>();
        for (int plane = 0; plane < planeCount; plane++) {
            addSpatialTileIndices(indices, plane, tilesAcross, tilesPerPlane);
        }
        return indices;
    }

    private void addSpatialTileIndices(List<Long> indices, int plane, long tilesAcross, long tilesPerPlane) {
        for (int tileY = minTileY; tileY <= maxTileY; tileY++) {
            for (int tileX = minTileX; tileX <= maxTileX; tileX++) {
                long spatialIndex = tileY * tilesAcross + tileX;
                indices.add(plane * tilesPerPlane + spatialIndex);
            }
        }
    }

    private long tilesAcross() {
        return ceilDiv(ifd.width(), ifd.tileWidth());
    }

    private long tilesDown() {
        return ceilDiv(ifd.height(), ifd.tileHeight());
    }

    private static long ceilDiv(long numerator, long denominator) {
        return (numerator + denominator - 1) / denominator;
    }

    private static Rectangle clampToImageBounds(CogIfd ifd, Rectangle requestedPixels) {
        int startX = Math.max(0, requestedPixels.x);
        int startY = Math.max(0, requestedPixels.y);
        int endX = clampedEnd(ifd.width(), requestedPixels.x, requestedPixels.width);
        int endY = clampedEnd(ifd.height(), requestedPixels.y, requestedPixels.height);
        int width = Math.max(0, endX - startX);
        int height = Math.max(0, endY - startY);
        return new Rectangle(startX, startY, width, height);
    }

    /**
     * The end of a request along one axis, clamped to the image. Pixel coordinates are ints: an image larger than
     * {@link Integer#MAX_VALUE} pixels along the axis is read up to that limit.
     */
    private static int clampedEnd(long imageSize, int start, int length) {
        long requestedEnd = (long) start + length;
        long reachableEnd = Math.min(imageSize, Integer.MAX_VALUE);
        long end = Math.min(reachableEnd, requestedEnd);
        return (int) Math.max(0, end);
    }
}
