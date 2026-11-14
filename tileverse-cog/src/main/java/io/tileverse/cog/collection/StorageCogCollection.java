/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import static java.util.Objects.requireNonNull;

import io.tileverse.storage.RangeReader;
import io.tileverse.storage.Storage;
import io.tileverse.storage.StorageEntry;
import io.tileverse.storage.StorageFactory;
import io.tileverse.storage.StoragePattern;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The Cloud Optimized GeoTIFFs of a directory or a glob of a tileverse-storage container. A listing keeps the objects
 * with a TIFF extension, among the objects of the folder or matching the glob. The id of an item is its key relative to
 * the container. The collection owns the storage, and closing the collection closes it.
 *
 * <p>Hidden objects, with a file name starting with a dot, are not part of the collection. Hidden files and macOS
 * companions such as {@code ._scene.tif} are not data.
 *
 * <p>An object store can hold a key with an empty segment, such as {@code a//b.tif}, with a {@code .} or {@code ..}
 * segment, or with a backslash. Such a key is not part of the collection either. Read as a path, it names another
 * object or leaves the container, and the file storage on Windows reads a backslash as a separator.
 */
final class StorageCogCollection implements CogCollection {

    private static final Logger LOGGER = LoggerFactory.getLogger(StorageCogCollection.class);

    /** The number of folders remembered by a listing: enough to quote in a message. */
    private static final int FOLDER_SAMPLE = 3;

    /** Accepts the keys of a pattern without a glob. */
    private static final Predicate<String> ANY_KEY = key -> true;

    /** Accepts the keys of a folder: its direct children. */
    private static final Predicate<String> DIRECT_CHILDREN = key -> key.indexOf('/') < 0;

    private final CogLocation.Collection location;

    private final Storage storage;

    /** The pattern of a glob, parsed once, or empty for a folder. */
    private final Optional<StoragePattern> pattern;

    /** The keys of the folder, or the keys matching the pattern. */
    private final Predicate<String> accepted;

    /**
     * A collection over a storage opened by the caller, taking its ownership.
     *
     * @param location the container and pattern
     * @param storage the storage of the container
     */
    StorageCogCollection(CogLocation.Collection location, Storage storage) {
        this.location = requireNonNull(location, "location cannot be null");
        this.storage = requireNonNull(storage, "storage cannot be null");
        this.pattern = parsedPattern(location);
        this.accepted = acceptedKeys(pattern);
    }

    /**
     * Opens the container of {@code location}.
     *
     * @param location the container and pattern
     * @param storageParams the {@code storage.*} connection parameters
     * @return the collection
     * @throws IOException if the container cannot be opened, its backend has no listing, or the storage refuses the
     *     pattern of the glob, as with a {@code ..} segment
     */
    static StorageCogCollection open(CogLocation.Collection location, Properties storageParams) throws IOException {
        requireNonNull(location, "location cannot be null");
        requireNonNull(storageParams, "storageParams cannot be null");
        requireValidPattern(location);
        Storage storage = openStorage(location, storageParams);
        try {
            requireListing(storage, location);
        } catch (IOException e) {
            closeQuietly(storage, e);
            throw e;
        }
        return new StorageCogCollection(location, storage);
    }

    /** A glob the storage would refuse fails here, before any storage is opened, not at the first listing. */
    private static void requireValidPattern(CogLocation.Collection location) throws IOException {
        try {
            parsedPattern(location);
        } catch (IllegalArgumentException e) {
            throw new IOException("cannot open " + location.url() + ": " + reasonOf(e), e);
        }
    }

    private static Storage openStorage(CogLocation.Collection location, Properties storageParams) throws IOException {
        try {
            return StorageFactory.open(location.container(), storageParams);
        } catch (RuntimeException e) {
            throw new IOException("cannot open " + location.container() + ": " + reasonOf(e), e);
        }
    }

    /**
     * The grammar rejects plain HTTP already. This check covers a provider named by the parameters and having no
     * listing.
     */
    private static void requireListing(Storage storage, CogLocation.Collection location) throws IOException {
        if (!storage.capabilities().list()) {
            throw new IOException(location.url() + " cannot be listed: the "
                    + storage.baseUri().getScheme() + " backend has no listing");
        }
    }

    @Override
    public String location() {
        return location.container().toString();
    }

    @Override
    public String scope() {
        if (isFolder()) {
            return "the objects directly under " + location.container();
        }
        return "the objects matching " + location.pattern() + " under " + location.container();
    }

    /**
     * Lists the container up to a bound. A folder lists its direct children. A glob lists the container too, with its
     * descendants when the pattern crosses folders, and the pattern is applied here: the storage would apply it before
     * answering, leaving the entries examined uncounted.
     */
    @Override
    public CogListing list(int maxEntries, int maxItems) throws IOException {
        requireAtLeastOne(maxEntries, "maxEntries");
        requireAtLeastOne(maxItems, "maxItems");
        try (Stream<StorageEntry> entries = walk()) {
            return scan(entries.iterator(), maxEntries, maxItems);
        } catch (RuntimeException e) {
            throw new IOException("cannot list " + scope() + ": " + reasonOf(e), e);
        }
    }

    private static void requireAtLeastOne(int bound, String name) {
        if (bound < 1) {
            throw new IllegalArgumentException(name + " must be at least 1: " + bound);
        }
    }

    /** The entries to examine: the children of a folder, or the storage's unfiltered walk for the pattern. */
    private Stream<StorageEntry> walk() {
        if (pattern.isEmpty()) {
            return storage.list("");
        }
        StoragePattern parsed = pattern.get();
        String walked = parsed.walkDescendants() ? parsed.prefix() + "**" : parsed.prefix();
        return storage.list(walked);
    }

    /** Keeps the items of a listing until a bound stops it. An entry past a bound is not consumed. */
    private CogListing scan(Iterator<StorageEntry> entries, int maxEntries, int maxItems) {
        SortedMap<String, CogCollection.Item> byId = new TreeMap<>();
        List<String> folders = new ArrayList<>();
        int examined = 0;
        while (byId.size() < maxItems && examined < maxEntries && entries.hasNext()) {
            StorageEntry entry = entries.next();
            examined++;
            if (entry instanceof StorageEntry.File file) {
                addIfAnItem(byId, file);
            } else {
                rememberFolder(folders, entry.key());
            }
        }
        // Asked once more at a bound: the answer tells a scope of exactly that size from a larger one.
        boolean complete = !entries.hasNext();
        return new CogListing(byId, complete, foldersToReport(folders));
    }

    private void addIfAnItem(SortedMap<String, CogCollection.Item> byId, StorageEntry.File file) {
        String key = file.key();
        if (isAnItem(key)) {
            byId.put(key, new StorageItem(file));
        }
    }

    private static void rememberFolder(List<String> folders, String key) {
        if (folders.size() < FOLDER_SAMPLE) {
            String folder = key.endsWith("/") ? key : key + "/";
            folders.add(folder);
        }
    }

    /** The folders left out by a folder listing. A glob states its own search scope. */
    private List<String> foldersToReport(List<String> folders) {
        if (isFolder()) {
            return folders;
        }
        return List.of();
    }

    /**
     * Asks the storage for the key {@code id}, with one metadata request. An id produced by no listing is not asked
     * for: without a TIFF extension, hidden, unsafe as a key, or rejected by the folder or the pattern.
     */
    @Override
    public Optional<CogCollection.Item> find(String id) throws IOException {
        requireNonNull(id, "id cannot be null");
        if (!isAnItem(id)) {
            return Optional.empty();
        }
        try {
            Optional<StorageEntry.File> entry = storage.stat(id);
            if (entry.isEmpty()) {
                return Optional.empty();
            }
            CogCollection.Item item = new StorageItem(entry.get());
            return Optional.of(item);
        } catch (RuntimeException e) {
            throw new IOException("cannot look up " + id + " among " + scope() + ": " + reasonOf(e), e);
        }
    }

    /**
     * Whether {@code key} names an item of the collection. A listing and a lookup both decide here: an id reported by
     * a listing is an id answered by a lookup.
     *
     * @param key the key of a listed entry, or the id of a lookup
     */
    private boolean isAnItem(String key) {
        if (!accepted.test(key) || !CogLocation.endsWithTiffExtension(key)) {
            return false;
        }
        if (isHidden(key)) {
            LOGGER.debug("{} under {} is hidden and is not part of the collection", key, location.container());
            return false;
        }
        if (!staysInTheContainer(key)) {
            LOGGER.debug(
                    "{} under {} has an empty segment, a dot segment or a backslash and is not part of the collection",
                    key,
                    location.container());
            return false;
        }
        return true;
    }

    /**
     * The pattern of a glob location, checked and parsed, or empty for a folder.
     *
     * @throws IllegalArgumentException if the pattern is not safe for the storage, as with a {@code ..} segment
     */
    private static Optional<StoragePattern> parsedPattern(CogLocation.Collection location) {
        String glob = location.pattern();
        if (glob.isEmpty()) {
            return Optional.empty();
        }
        // The storage checks a pattern handed to it; the walk hands it another one, made from this pattern.
        Storage.requireSafePattern(glob);
        return Optional.of(StoragePattern.parse(glob));
    }

    /** The keys of the folder, or the keys matching the pattern, with the matcher used by the storage. */
    private static Predicate<String> acceptedKeys(Optional<StoragePattern> pattern) {
        if (pattern.isEmpty()) {
            return DIRECT_CHILDREN;
        }
        Optional<Predicate<String>> matcher = pattern.get().matcher();
        return matcher.orElse(ANY_KEY);
    }

    private boolean isFolder() {
        return pattern.isEmpty();
    }

    private static boolean isHidden(String key) {
        String fileName = key.substring(key.lastIndexOf('/') + 1);
        return fileName.startsWith(".");
    }

    /**
     * Whether {@code key} names an object of the container: no empty segment, nothing leaving the container, and no
     * backslash, a separator for the file storage on Windows.
     */
    private static boolean staysInTheContainer(String key) {
        if (key.startsWith("/") || key.contains("//") || key.indexOf('\\') >= 0) {
            return false;
        }
        try {
            Storage.requireSafeKey(key);
            return true;
        } catch (IllegalArgumentException unsafe) {
            return false;
        }
    }

    /** Releases the storage. Items listed before can no longer open. Safe to call more than once. */
    @Override
    public void close() throws IOException {
        storage.close();
    }

    private static void closeQuietly(Storage storage, Exception primaryFailure) {
        try {
            storage.close();
        } catch (IOException | RuntimeException closeFailure) {
            primaryFailure.addSuppressed(closeFailure);
        }
    }

    private static String reasonOf(Exception failure) {
        return Objects.toString(failure.getMessage(), failure.getClass().getName());
    }

    /**
     * An object of the storage, listed or found. The size of its entry spares the metadata request of the first read.
     */
    private final class StorageItem implements CogCollection.Item {

        private final StorageEntry.File entry;

        StorageItem(StorageEntry.File entry) {
            this.entry = entry;
        }

        @Override
        public String id() {
            return entry.key();
        }

        /** A plain concatenation, never parsed, keeps odd keys harmless in messages. */
        @Override
        public String uri() {
            String container = location.container().toString();
            if (container.endsWith("/")) {
                return container + entry.key();
            }
            return container + "/" + entry.key();
        }

        @Override
        public RangeReader open() {
            return storage.openRangeReader(entry);
        }
    }
}
