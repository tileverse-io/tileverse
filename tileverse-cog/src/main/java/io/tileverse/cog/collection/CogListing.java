/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import static java.util.Objects.requireNonNull;

import java.util.Collections;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The result of a bounded listing of a {@link CogCollection}.
 *
 * @param byId the items in natural order of id, unmodifiable; empty when nothing is listed
 * @param complete whether no entry follows the last one examined: a collection of exactly the size of a bound is listed
 *     to its end
 * @param folders up to three folders seen and not searched, ending in a slash, for a message; empty for a collection
 *     without folders or reporting none, as a glob does
 */
public record CogListing(SortedMap<String, CogCollection.Item> byId, boolean complete, List<String> folders) {

    public CogListing {
        requireNonNull(byId, "byId cannot be null");
        requireNonNull(folders, "folders cannot be null");
        byId = Collections.unmodifiableSortedMap(new TreeMap<>(byId));
        folders = List.copyOf(folders);
    }
}
