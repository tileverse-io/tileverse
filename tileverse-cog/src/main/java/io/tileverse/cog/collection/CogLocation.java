/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import static java.util.Objects.requireNonNull;

import io.tileverse.storage.StorageConfig;
import io.tileverse.storage.http.HttpStorageProvider;
import java.net.URI;
import java.net.URISyntaxException;
import java.util.Locale;
import java.util.Properties;

/**
 * What a COG URL names: one object, a container of objects, or a location that may be either until the storage is
 * probed. Parsing reads the URL and the storage provider named by the storage parameters, with no storage access.
 *
 * <p>The rules apply in order, and the first matching rule decides:
 *
 * <ol>
 *   <li>a {@code *} makes a glob
 *   <li>a trailing slash, or a bare bucket such as {@code s3://bucket}, makes a directory
 *   <li>a {@code .tif} or {@code .tiff} extension, or any HTTP(S) URL, makes a single object
 *   <li>anything else is {@link Probed probed}
 * </ol>
 *
 * <p>Plain HTTP(S) has no listing. A glob or a directory on an HTTP(S) URL is rejected unless the storage parameters
 * name another storage provider, the one listing it. An HTTP(S) location must start with {@code http://} or
 * {@code https://}, and a URL with {@code ://} must also parse as a {@link URI}.
 *
 * <p>The rules read a URL with {@code ://} without its query and fragment. A bare path keeps {@code ?} and {@code #} as
 * file name characters.
 */
public sealed interface CogLocation {

    /** The URL as given, query included: a presigned URL needs its signature to open. */
    String url();

    /** One Cloud Optimized GeoTIFF, opened by key with no listing. */
    record SingleObject(String url) implements CogLocation {}

    /**
     * A container listed for its Cloud Optimized GeoTIFFs.
     *
     * @param url the URL as given
     * @param container the directory, bucket or prefix to list
     * @param pattern the listing pattern relative to the container: empty for the immediate children, a glob otherwise
     */
    record Collection(String url, URI container, String pattern) implements CogLocation {}

    /**
     * A URL on a listable scheme with a last path segment without extension. It may name an object or a container, and
     * the URL cannot tell which. The caller asks the storage, with one metadata request for {@link #name()} under
     * {@link #parent()}.
     */
    record Probed(String url) implements CogLocation {

        /** The container holding the probed name. */
        public URI parent() {
            String location = LocationUrls.locationOf(url);
            int nameStart = LocationUrls.lastSegmentStart(location);
            String parentLocation = location.substring(0, nameStart);
            return containerUri(url, parentLocation);
        }

        /** The last path segment: the key to look up under {@link #parent()}. */
        public String name() {
            return LocationUrls.lastSegmentOf(url);
        }

        /** This location read as a directory. */
        public Collection asCollection() {
            String directory = LocationUrls.locationOf(url) + "/";
            URI container = containerUri(url, directory);
            return new Collection(url, container, "");
        }
    }

    /**
     * Classifies {@code url}.
     *
     * @param url an absolute URI or a filesystem path
     * @param storageParams the {@code storage.*} parameters, read for the provider named by them
     * @return the location
     * @throws IllegalArgumentException if {@code url} is not a valid URI or filesystem path, is an HTTP(S) URL missing
     *     its {@code //}, uses a brace or a bracket in a URL with {@code ://} or in a glob pattern, or names a glob or
     *     a directory on HTTP(S) while the parameters name no provider with listing
     */
    static CogLocation parse(String url, Properties storageParams) {
        requireNonNull(url, "url cannot be null");
        requireNonNull(storageParams, "storageParams cannot be null");
        if (LocationUrls.hasScheme(url)) {
            String location = LocationUrls.withoutQueryAndFragment(url);
            rejectBracesAndBrackets(url, location);
            return parseUri(url, location, storageParams);
        }
        return parsePath(url);
    }

    /**
     * Whether {@code location} names a TIFF by its extension, {@code .tif} or {@code .tiff} in upper or lower case. The
     * query or fragment of a URL with {@code ://} is ignored: a presigned URL's signature is no part of the object
     * name.
     *
     * @param location a URL or path
     * @return true for a TIFF extension
     */
    static boolean hasTiffExtension(String location) {
        return endsWithTiffExtension(LocationUrls.locationOf(location));
    }

    /**
     * Whether {@code name} ends with {@code .tif} or {@code .tiff}, in any letter case.
     *
     * @param name a key or a location, taken as it is
     * @return true for a TIFF extension
     */
    static boolean endsWithTiffExtension(String name) {
        String lowerCased = name.toLowerCase(Locale.ROOT);
        return lowerCased.endsWith(".tif") || lowerCased.endsWith(".tiff");
    }

    /**
     * Braces and brackets are glob syntax in the storage and in other tools. Naming them explains the failure better
     * than a URI syntax error does. A bare path keeps them as literal file name characters outside its glob pattern.
     */
    private static void rejectBracesAndBrackets(String url, String part) {
        for (char offending : new char[] {'{', '}', '[', ']'}) {
            if (part.indexOf(offending) >= 0) {
                throw new IllegalArgumentException(
                        url + " uses " + offending + ", which a COG URL does not support; a glob uses * and **");
            }
        }
    }

    /**
     * The rules of the grammar for a URL with {@code ://}, read from its strict {@link URI}. An HTTP(S) URL without a
     * glob or a trailing slash stays one object for a named provider too: a presigned URL must never be probed.
     */
    private static CogLocation parseUri(String url, String location, Properties storageParams) {
        URI uri = strictUri(url, location);
        boolean http = isHttp(uri.getScheme());
        boolean plainHttp = http && !namesAnotherProvider(storageParams);
        int star = location.indexOf('*');
        if (star >= 0) {
            requireListable(plainHttp, url);
            return globCollection(url, location, star);
        }
        if (endsWithSeparator(location)) {
            requireListable(plainHttp, url);
            return new Collection(url, uri, "");
        }
        boolean bareBucket = uri.getPath().isEmpty();
        if (bareBucket) {
            requireListable(plainHttp, url);
            URI root = containerUri(url, location + "/");
            return new Collection(url, root, "");
        }
        if (http || hasTiffExtension(location)) {
            return new SingleObject(url);
        }
        return new Probed(url);
    }

    /**
     * The rules of the grammar for a location without {@code ://}, such as a filesystem path or
     * {@code file:coverages/scene.tif}, read as given. An HTTP(S) URL missing its {@code //} is rejected first. The
     * glob rule converts only the container cut from the glob, because a Windows path rejects a {@code *}. The other
     * rules start by converting the whole location, to reject a string that is not a path.
     */
    private static CogLocation parsePath(String url) {
        rejectMalformedHttp(url);
        int star = url.indexOf('*');
        if (star >= 0) {
            return pathGlob(url, star);
        }
        URI uri = StorageConfig.convertToURI(url);
        if (endsWithSeparator(url)) {
            return new Collection(url, uri, "");
        }
        if (hasTiffExtension(url)) {
            return new SingleObject(url);
        }
        return new Probed(url);
    }

    /**
     * An HTTP(S) URL missing its {@code //}, such as {@code https:/host/cog} or {@code http:host/cog}, names no host:
     * the storage backends fail on it with an unrelated error, at times after seconds of credential discovery.
     */
    private static void rejectMalformedHttp(String url) {
        if (startsWithHttpScheme(url)) {
            throw new IllegalArgumentException(
                    url + " is not a valid URL: an HTTP location starts with http:// or https://");
        }
    }

    /**
     * The glob of a bare path, rejecting a brace or a bracket in its pattern and writing the pattern with {@code /}:
     * the storage matches {@code /}-separated keys and reads a {@code \} as an escape.
     */
    private static Collection pathGlob(String url, int star) {
        requireDirectory(url, star);
        Collection glob = globCollection(url, url, star);
        rejectBracesAndBrackets(url, glob.pattern());
        String pattern = glob.pattern().replace('\\', '/');
        return new Collection(url, glob.container(), pattern);
    }

    /**
     * A bare glob names its directory, as a bare file name does: {@code ./} for the working directory. Without one the
     * container is empty, and the failure of its conversion does not name the URL.
     */
    private static void requireDirectory(String url, int star) {
        boolean noDirectory = LocationUrls.lastSeparator(url, star) < 0;
        if (noDirectory) {
            throw new IllegalArgumentException(
                    url + " names no directory: write ./" + url + " to list the working directory");
        }
    }

    /** Whether {@code location} starts with {@code http:} or {@code https:}, ignoring case. */
    private static boolean startsWithHttpScheme(String location) {
        int colon = location.indexOf(':');
        return colon > 0 && isHttp(location.substring(0, colon));
    }

    /** Splits {@code location} at the last separator before its first {@code *}: the container, then the pattern. */
    private static Collection globCollection(String url, String location, int star) {
        int patternStart = LocationUrls.lastSeparator(location, star) + 1;
        String containerLocation = location.substring(0, patternStart);
        String pattern = location.substring(patternStart);
        URI container = containerUri(url, containerLocation);
        return new Collection(url, container, pattern);
    }

    /** Converts a container cut from {@code url}: strictly for a URL with {@code ://}, as a path otherwise. */
    private static URI containerUri(String url, String containerLocation) {
        if (LocationUrls.hasScheme(containerLocation)) {
            return strictUri(url, containerLocation);
        }
        return StorageConfig.convertToURI(containerLocation);
    }

    /**
     * A URL with {@code ://} must parse as a {@link URI}: the path fallback of {@link StorageConfig#convertToURI} would
     * read {@code s3://bucket/my dir/} as a local directory.
     */
    private static URI strictUri(String url, String location) {
        try {
            return new URI(location);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(url + " is not a valid URI: " + e.getReason(), e);
        }
    }

    /**
     * Whether the storage parameters name a storage provider other than the HTTP one. The storage reads an HTTP(S)
     * URL through a provider of object storage only when the parameters name it, and through plain HTTP otherwise.
     */
    private static boolean namesAnotherProvider(Properties storageParams) {
        String named = storageParams.getProperty(StorageConfig.PROVIDER_ID_KEY, "");
        String provider = named.trim();
        return !provider.isEmpty() && !HttpStorageProvider.ID.equalsIgnoreCase(provider);
    }

    private static void requireListable(boolean plainHttp, String url) {
        if (plainHttp) {
            throw new IllegalArgumentException(
                    url + " cannot be listed over plain HTTP(S): select the storage provider of its bucket ("
                            + StorageConfig.PROVIDER_ID_KEY + ": s3, azure, azure-datalake or gcs), or list through"
                            + " s3://, az://, gs:// or a local path");
        }
    }

    private static boolean isHttp(String scheme) {
        return "http".equalsIgnoreCase(scheme) || "https".equalsIgnoreCase(scheme);
    }

    private static boolean endsWithSeparator(String location) {
        return location.endsWith("/") || location.endsWith("\\");
    }
}
