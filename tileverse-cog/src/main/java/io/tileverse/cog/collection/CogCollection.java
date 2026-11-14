/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import io.tileverse.storage.RangeReader;
import java.io.Closeable;
import java.io.IOException;
import java.util.Optional;
import java.util.Properties;

/**
 * A set of Cloud Optimized GeoTIFFs, listed up to a bound and opened one item at a time.
 *
 * <p>{@link #open} lists a directory or a glob of a tileverse-storage container. The interface does not assume a
 * storage folder, and a collection may come from a catalog of assets instead. An {@link Item item} is identified by an
 * id unique within the collection, reports an absolute URI, and opens itself, because the items of a collection may
 * live on several storages.
 */
public interface CogCollection extends Closeable {

    /**
     * Opens the collection of a directory or a glob of a storage container. The id of an item is its key relative to
     * the container, extension included: {@code 2024/scene.tif}. The collection leaves out the hidden objects, with a
     * file name starting with a dot, and the keys with an empty segment, a {@code .} or {@code ..} segment, or a
     * backslash.
     *
     * @param location the container and its pattern, as parsed by {@link CogLocation#parse}
     * @param storageParams the {@code storage.*} connection parameters
     * @return the collection, owning the storage opened for it
     * @throws IOException if the container cannot be opened, its backend has no listing, or the storage refuses the
     *     pattern of the glob, as with a {@code ..} segment
     */
    static CogCollection open(CogLocation.Collection location, Properties storageParams) throws IOException {
        return StorageCogCollection.open(location, storageParams);
    }

    /**
     * Where the collection is, for messages: the container URI, or the catalog.
     *
     * @return the location
     */
    String location();

    /**
     * A noun phrase naming the listed objects, for messages: "the objects directly under s3://bucket/prefix/", "the
     * objects matching *.tif under s3://bucket/prefix/".
     *
     * @return the phrase
     */
    String scope();

    /**
     * Lists the items by id, up to a bound.
     *
     * @param maxEntries the most entries to examine, objects and folders alike, at least 1: on object storage the cost
     *     of a listing is a request per page of entries examined, kept or not
     * @param maxItems the most items to keep, at least 1
     * @return the items found, and whether the listing reached the end of the collection
     * @throws IllegalArgumentException if a bound is below 1
     * @throws IOException if the collection cannot be listed
     */
    CogListing list(int maxEntries, int maxItems) throws IOException;

    /**
     * Finds the item of an id without listing the collection.
     *
     * @param id the id of an item, as a listing reports it
     * @return the item, or empty when the collection has none under that id; empty too, with no request, for an id
     *     produced by no listing
     * @throws IOException if the collection cannot be asked
     */
    Optional<Item> find(String id) throws IOException;

    /** One Cloud Optimized GeoTIFF of a collection: its id, where it is, and its bytes. */
    interface Item {

        /**
         * The id of the item within its collection: {@link CogCollection#find} answers the item for this id. The id is
         * an opaque string, not necessarily a path. A collection listing a storage container uses the key relative to
         * the container.
         *
         * @return the id
         */
        String id();

        /**
         * The location of the item as an absolute URL, to name it in messages. A collection listing a storage container
         * joins the URL of the container and the key as they are, without percent-encoding. To read the item, call
         * {@link #open()}.
         *
         * @return the location
         */
        String uri();

        /**
         * Opens the bytes of the item. The caller owns the reader and closes it before closing the collection.
         *
         * @return the reader
         * @throws io.tileverse.storage.StorageException if the item cannot be opened; a missing object may fail at the
         *     first read instead, depending on the backend
         */
        RangeReader open();
    }
}
