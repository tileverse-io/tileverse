/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.compression;

import com.aayushatharva.brotli4j.Brotli4jLoader;
import com.aayushatharva.brotli4j.decoder.BrotliInputStream;
import java.io.IOException;
import java.io.InputStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decodes Brotli streams with the native brotli4j library when the application has brotli4j on its classpath, and
 * with the slower pure-Java decoder of {@code org.brotli:dec} otherwise. When brotli4j is present but its native
 * library cannot load on this platform, decoding falls back to the pure-Java decoder, and one warning is logged.
 */
final class BrotliDecoder {

    private static final Logger LOGGER = LoggerFactory.getLogger(BrotliDecoder.class);

    private static final String BROTLI4J_LOADER = "com.aayushatharva.brotli4j.Brotli4jLoader";

    private static final BrotliDecoder NATIVE = new BrotliDecoder(true);

    private static final BrotliDecoder PURE_JAVA = new BrotliDecoder(false);

    private final boolean nativeLibrary;

    private BrotliDecoder(boolean nativeLibrary) {
        this.nativeLibrary = nativeLibrary;
    }

    /** Returns the native decoder if brotli4j loaded on this platform, or the pure-Java decoder otherwise. */
    static BrotliDecoder nativeOrPureJava() {
        return NativeAvailability.DECODER;
    }

    /** Returns the pure-Java decoder, regardless of the availability of the native library. */
    static BrotliDecoder pureJava() {
        return PURE_JAVA;
    }

    boolean isNative() {
        return nativeLibrary;
    }

    /**
     * Returns a stream over the decoded bytes of {@code compressed}. A corrupt or truncated stream fails with an
     * {@link IOException} while it is read. Closing the returned stream frees the native decoder state and closes
     * {@code compressed}.
     */
    InputStream decode(InputStream compressed) throws IOException {
        if (nativeLibrary) {
            return Brotli4j.decode(compressed);
        }
        return pureJavaStream(compressed);
    }

    // Fully qualified because its simple name is the same as the imported native stream
    private static InputStream pureJavaStream(InputStream compressed) throws IOException {
        return new org.brotli.dec.BrotliInputStream(compressed);
    }

    /**
     * Checks for brotli4j and its native library on first use, in a holder class to run the check and log once for the
     * life of the JVM.
     */
    private static final class NativeAvailability {

        static final BrotliDecoder DECODER = select();

        private static BrotliDecoder select() {
            if (!brotli4jOnClasspath()) {
                LOGGER.debug("brotli4j is not on the classpath, decoding Brotli with the pure-Java decoder");
                return PURE_JAVA;
            }
            if (Brotli4j.isAvailable()) {
                return NATIVE;
            }
            String cause = Brotli4j.unavailabilityCause();
            LOGGER.warn("Brotli native library failed to load, decoding with the slower pure-Java decoder: {}", cause);
            return PURE_JAVA;
        }

        private static boolean brotli4jOnClasspath() {
            try {
                Class.forName(BROTLI4J_LOADER, false, BrotliDecoder.class.getClassLoader());
                return true;
            } catch (ClassNotFoundException | LinkageError e) {
                return false;
            }
        }
    }

    /**
     * The only class referring to brotli4j, an optional dependency. Without brotli4j on the classpath, the JVM fails to
     * link a class referring to it. The decoder calls this class only after finding brotli4j.
     */
    private static final class Brotli4j {

        private Brotli4j() {}

        static boolean isAvailable() {
            return Brotli4jLoader.isAvailable();
        }

        static String unavailabilityCause() {
            return String.valueOf(Brotli4jLoader.getUnavailabilityCause());
        }

        static InputStream decode(InputStream compressed) throws IOException {
            return new BrotliInputStream(compressed);
        }
    }
}
