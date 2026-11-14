/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Reads Cloud Optimized GeoTIFF files through the tileverse-storage {@link io.tileverse.storage.RangeReader}. The
 * package parses the TIFF and BigTIFF structure itself: the header, the image file directories and the tile index. It
 * compiles against the JDK, tileverse and the SLF4J API, and against no TIFF library.
 *
 * <p>{@link io.tileverse.cog.CogImage} is the entry point. It opens a file, verifies its layout, and presents pixel
 * windows of its resolution levels as {@link io.tileverse.cog.CogWindow}s. A window decodes its pixels with a TIFF
 * {@link javax.imageio.ImageReader} registered with {@link javax.imageio.ImageIO}, or hands its TIFF stream to the
 * reader of the caller.
 */
package io.tileverse.cog;
