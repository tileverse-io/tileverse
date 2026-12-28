/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * The {@link HttpOrigin}s of the HTTP servers read by the process, one per scheme, host and port. The Storages reading
 * from a server share its origin, regardless of their {@code HttpClient} and their credentials. An origin is kept until
 * the process ends.
 */
@NullMarked
@SuppressWarnings("java:S6548") // one set of origins per process; tests build sets of their own
final class HttpOrigins {

    private static final HttpOrigins PROCESS_WIDE = new HttpOrigins(HttpClientSettings::ofProcess);

    private final Supplier<HttpClientSettings> settings;
    private final Map<String, HttpOrigin> origins = new ConcurrentHashMap<>();

    /** @param settings the settings of the origins, read each time an origin is created */
    HttpOrigins(Supplier<HttpClientSettings> settings) {
        this.settings = settings;
    }

    static HttpOrigins processWide() {
        return PROCESS_WIDE;
    }

    /**
     * Returns the origin of the server named by {@code uri}.
     *
     * @throws IllegalArgumentException if the origin is new and a process setting has an invalid value
     */
    HttpOrigin of(URI uri) {
        return origins.computeIfAbsent(
                serverOf(uri), server -> new HttpOrigin(server, settings.get(), System::nanoTime));
    }

    /** Forgets the origin of the server named by {@code uri}, for tests: the next one starts clean. */
    void forget(URI uri) {
        origins.remove(serverOf(uri));
    }

    /**
     * Returns the scheme, host and port of {@code uri}, with the default port filled in. {@link URI} finds no host in
     * some names, such as those with an underscore. The authority takes its place then, without the user info.
     */
    private static String serverOf(URI uri) {
        String scheme = lowerCase(uri.getScheme());
        if (uri.getHost() == null) {
            String authority = lowerCase(uri.getAuthority());
            return scheme + "://" + withoutUserInfo(authority);
        }
        return scheme + "://" + lowerCase(uri.getHost()) + ":" + portOf(uri, scheme);
    }

    private static String withoutUserInfo(String authority) {
        int endOfUserInfo = authority.lastIndexOf('@');
        return authority.substring(endOfUserInfo + 1);
    }

    private static int portOf(URI uri, String scheme) {
        if (uri.getPort() != -1) {
            return uri.getPort();
        }
        return "https".equals(scheme) ? 443 : 80;
    }

    private static String lowerCase(@Nullable String text) {
        if (text == null) {
            return "";
        }
        return text.toLowerCase(Locale.ROOT);
    }
}
