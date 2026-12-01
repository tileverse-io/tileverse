/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Compression codecs for the tile formats: none, gzip, Brotli and Zstandard.
 *
 * <p>{@link io.tileverse.compression.Codec} decompresses the bytes of a {@link java.nio.ByteBuffer} into a stream. gzip
 * decodes with a native library and falls back to a pure-Java decoder on platforms without it. Brotli decodes with a
 * pure-Java decoder, or with the native Brotli4j library when the application adds it.
 */
@NullMarked
package io.tileverse.compression;

import org.jspecify.annotations.NullMarked;
