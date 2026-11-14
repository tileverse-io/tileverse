/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

/**
 * How the text of a COG URL is read, for the rules of {@link CogLocation}. A URL with {@code ://} is read without its
 * query and fragment. A bare path keeps {@code ?} and {@code #} as file name characters. Both {@code /} and a Windows
 * {@code \} separate the segments of a path.
 */
final class LocationUrls {

    private LocationUrls() {}

    /** The last path segment of the part of {@code url} read by the rules: an object name, extension included. */
    static String lastSegmentOf(String url) {
        String location = locationOf(url);
        return location.substring(lastSegmentStart(location));
    }

    /**
     * The part of {@code url} read by the rules: a URL with {@code ://} without its query and fragment, a bare path as
     * given.
     */
    static String locationOf(String url) {
        if (hasScheme(url)) {
            return withoutQueryAndFragment(url);
        }
        return url;
    }

    /**
     * Whether {@code location} matches {@code ^[A-Za-z][A-Za-z0-9+.-]*://}, as {@code s3://bucket} and
     * {@code file:///data} do.
     */
    static boolean hasScheme(String location) {
        int schemeEnd = location.indexOf("://");
        if (schemeEnd <= 0) {
            return false;
        }
        String scheme = location.substring(0, schemeEnd);
        return isAsciiLetter(scheme.charAt(0)) && scheme.chars().allMatch(LocationUrls::isSchemeCharacter);
    }

    private static boolean isSchemeCharacter(int character) {
        return isAsciiLetter(character) || (character >= '0' && character <= '9') || "+-.".indexOf(character) >= 0;
    }

    private static boolean isAsciiLetter(int character) {
        return (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z');
    }

    /**
     * Drops the query and fragment: a presigned URL's signature is no part of the object name. They start at the first
     * {@code ?} or {@code #}, and a {@code ?} after a {@code #} belongs to the fragment.
     */
    static String withoutQueryAndFragment(String location) {
        for (int index = 0; index < location.length(); index++) {
            char character = location.charAt(index);
            if (character == '?' || character == '#') {
                return location.substring(0, index);
            }
        }
        return location;
    }

    /** Where the last path segment of {@code location} begins. */
    static int lastSegmentStart(String location) {
        return lastSeparator(location, location.length()) + 1;
    }

    /** The last {@code /} or Windows {@code \} before {@code end}, or -1. */
    static int lastSeparator(String location, int end) {
        return Math.max(location.lastIndexOf('/', end - 1), location.lastIndexOf('\\', end - 1));
    }
}
