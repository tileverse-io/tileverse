/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.tileverse.cog.Fixtures;
import io.tileverse.storage.NotFoundException;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.Storage;
import io.tileverse.storage.StorageEntry;
import io.tileverse.storage.StorageException;
import io.tileverse.storage.StorageFactory;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.SortedMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * Holds {@link StorageCogCollection} over a folder of fixture copies standing in for a bucket: what a listing keeps,
 * what it skips, how an item is found and opened, and how failures read.
 */
class StorageCogCollectionTest {

    private static final int NO_BOUND = Integer.MAX_VALUE;

    @TempDir
    Path folder;

    private CogCollection collection;

    /** The storage of a collection opened by {@link #openRecording}, recording the requests made to it. */
    private Storage storage;

    @AfterEach
    void closeCollection() throws IOException {
        if (collection != null) {
            collection.close();
        }
    }

    @Test
    void directoryListsItsTiffs() throws IOException {
        FixtureFolder.put(folder, "b.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "A.TIF", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "nested/c.tif", Fixtures.COG_DEFLATE);
        Files.writeString(folder.resolve("notes.txt"), "not a raster");
        Files.createDirectories(folder.resolve("folder.tif"));

        SortedMap<String, CogCollection.Item> items = listAll(directoryUrl());

        assertThat(items.keySet()).containsExactly("A.TIF", "b.tif");
    }

    // The pattern matches the letter case as written: A.TIF does not match *.tif.
    @Test
    void globListsNestedTiffs() throws IOException {
        FixtureFolder.put(folder, "b.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "A.TIF", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "nested/Deep/c.tif", Fixtures.COG_DEFLATE);

        SortedMap<String, CogCollection.Item> items = listAll(globUrl("**/*.tif"));

        assertThat(items.keySet()).containsExactly("b.tif", "nested/Deep/c.tif");
    }

    @Test
    void keyWithSpacesListsAndOpens() throws IOException {
        Path file = FixtureFolder.put(folder, "my scene.tif", Fixtures.COG_DEFLATE);

        CogCollection.Item item = listAll(directoryUrl()).get("my scene.tif");

        assertThat(item.uri()).isEqualTo(folder.toUri() + "my scene.tif");
        try (RangeReader reader = item.open()) {
            assertThat(reader.size()).hasValue(Files.size(file));
        }
    }

    @Test
    void globOfFoldersListsNothing() throws IOException {
        FixtureFolder.put(folder, "2024-a/scene.tif", Fixtures.COG_DEFLATE);

        CogListing listing = open(globUrl("2024-*/")).list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId()).isEmpty();
        assertThat(listing.complete()).isTrue();
    }

    @Test
    void emptyDirectoryListsNothing() throws IOException {
        CogListing listing = open(directoryUrl()).list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId()).isEmpty();
        assertThat(listing.complete()).isTrue();
    }

    @Test
    void hiddenObjectsAreNotListed() throws IOException {
        FixtureFolder.put(folder, ".hidden.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "a/._scene.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "a/scene.tif", Fixtures.COG_DEFLATE);

        SortedMap<String, CogCollection.Item> items = listAll(globUrl("**/*.tif"));

        assertThat(items.keySet()).containsExactly("a/scene.tif");
    }

    static Stream<String> hiddenKeys() {
        return Stream.of(".tif", "._scene.tif", "..tif");
    }

    @ParameterizedTest
    @MethodSource("hiddenKeys")
    void dotFileNameIsNotListed(String key) throws IOException {
        openListing(file(key), file("a.tif"));

        CogListing listing = collection.list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId().keySet()).containsExactly("a.tif");
    }

    static Stream<String> keysRefusedAsIds() {
        return Stream.of("/x.tif", "a//b.tif", "2024/./y.tif", "a/../x.tif", "sub\\c.tif");
    }

    // A bucket can hold a key with an empty segment or a dot segment. A lookup refuses it as an id.
    @ParameterizedTest
    @MethodSource("keysRefusedAsIds")
    void unsafeKeyIsNotListed(String key) throws IOException {
        openGlobListing(file(key), file("2024/scene.tif"));

        CogListing listing = collection.list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId().keySet()).containsExactly("2024/scene.tif");
        assertThat(collection.find(key)).isEmpty();
    }

    // A bucket holds A.tif beside a.tif; a local folder cannot on a file system ignoring letter case.
    @Test
    void idsKeepLetterCaseApart() throws IOException {
        openListing(file("b.tif"), file("A.tif"), file("a.tif"), file("notes.txt"));

        CogListing listing = collection.list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId().keySet()).containsExactly("A.tif", "a.tif", "b.tif");
    }

    // Object storage reports a folder as a prefix; a directory may come without its slash.
    @Test
    void foldersAreReportedWithASlash() throws IOException {
        openListing(
                new StorageEntry.Prefix("1/"),
                new StorageEntry.Directory("10", Optional.empty()),
                new StorageEntry.Prefix("11/"),
                new StorageEntry.Prefix("12/"));

        CogListing listing = collection.list(NO_BOUND, NO_BOUND);

        assertThat(listing.folders()).containsExactly("1/", "10/", "11/");
        assertThat(listing.byId()).isEmpty();
        assertThat(listing.complete()).isTrue();
    }

    @Test
    void entryLimitCountsEntriesNotKept() throws IOException {
        openListing(file("notes.txt"), new StorageEntry.Prefix("2024/"), file("a.tif"), file("b.tif"));

        CogListing listing = collection.list(3, NO_BOUND);

        assertThat(listing.byId().keySet()).containsExactly("a.tif");
        assertThat(listing.complete()).isFalse();
    }

    @Test
    void missingDirectoryFailsToOpen() {
        String url = folder.resolve("missing").toUri() + "/";

        assertThatThrownBy(() -> open(url))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("cannot open ")
                .hasMessageContaining("missing");
    }

    @Test
    void listingFailureNamesTheScope() {
        storage = mock(Storage.class);
        when(storage.list("")).thenThrow(new StorageException("503 Slow Down"));
        collection = new StorageCogCollection(locationOf("s3://bucket/prefix/"), storage);

        assertThatThrownBy(() -> collection.list(NO_BOUND, NO_BOUND))
                .isInstanceOf(IOException.class)
                .hasMessage("cannot list the objects directly under s3://bucket/prefix/: 503 Slow Down");
    }

    // The grammar passes the .. segment of a glob through; the collection refuses it before any listing.
    @Test
    void invalidPatternFailsToOpen() {
        String url = globUrl("*/../*.tif");

        assertThatThrownBy(() -> open(url))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith("cannot open ")
                .hasMessageContaining("*/../*.tif");
    }

    @Test
    void listingClosesTheStorageStream() throws IOException {
        AtomicBoolean closed = new AtomicBoolean();
        storage = mock(Storage.class);
        when(storage.list("")).thenAnswer(listing -> Stream.of(file("a.tif"), file("b.tif"))
                .onClose(() -> closed.set(true)));
        collection = new StorageCogCollection(locationOf("s3://bucket/prefix/"), storage);

        collection.list(1, NO_BOUND);

        assertThat(closed).as("the listing stream is closed").isTrue();
    }

    @Test
    void itemReportsIdUriAndBytes() throws IOException {
        Path file = FixtureFolder.put(folder, "2024/scene.tif", Fixtures.COG_DEFLATE);
        byte[] fileBytes = Files.readAllBytes(file);

        CogCollection.Item item = listAll(globUrl("**/*.tif")).get("2024/scene.tif");

        assertThat(item.id()).isEqualTo("2024/scene.tif");
        assertThat(item.uri()).isEqualTo(folder.toUri() + "2024/scene.tif");
        try (RangeReader reader = item.open()) {
            ByteBuffer firstByte = reader.readRange(0, 1);
            firstByte.flip();
            assertThat(firstByte.get()).isEqualTo(fileBytes[0]);
        }
    }

    @Test
    void removedObjectFailsToOpen() throws IOException {
        Path file = FixtureFolder.put(folder, "scene.tif", Fixtures.COG_DEFLATE);
        CogCollection.Item item = listAll(directoryUrl()).get("scene.tif");
        Files.delete(file);

        assertThatThrownBy(item::open).isInstanceOf(NotFoundException.class);
    }

    @Test
    void scopeAndLocation() throws IOException {
        FixtureFolder.put(folder, "scene.tif", Fixtures.COG_DEFLATE);

        CogCollection directory = open(directoryUrl());
        assertThat(directory.location()).isEqualTo(folder.toUri().toString());
        assertThat(directory.scope()).isEqualTo("the objects directly under " + folder.toUri());
        directory.close();

        CogCollection glob = open(globUrl("**/*.tif"));
        assertThat(glob.location()).isEqualTo(folder.toUri().toString());
        assertThat(glob.scope()).isEqualTo("the objects matching **/*.tif under " + folder.toUri());
    }

    @Test
    void closingReleasesTheStorage() throws IOException {
        FixtureFolder.put(folder, "scene.tif", Fixtures.COG_DEFLATE);
        open(directoryUrl());

        collection.close();

        assertThatThrownBy(() -> collection.list(NO_BOUND, NO_BOUND))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("closed");
    }

    @Test
    void listingWithinBoundsIsComplete() throws IOException {
        FixtureFolder.put(folder, "a.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "b.tif", Fixtures.COG_DEFLATE);

        CogListing listing = open(directoryUrl()).list(2, 2);

        assertThat(listing.byId().keySet()).containsExactly("a.tif", "b.tif");
        assertThat(listing.complete()).isTrue();
    }

    @Test
    void entryLimitMakesItIncomplete() throws IOException {
        FixtureFolder.put(folder, "a.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "b.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "c.tif", Fixtures.COG_DEFLATE);

        CogListing listing = open(directoryUrl()).list(2, NO_BOUND);

        assertThat(listing.byId()).hasSize(2);
        assertThat(listing.complete()).isFalse();
    }

    @Test
    void itemLimitStopsTheListing() throws IOException {
        FixtureFolder.put(folder, "a.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "b.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "c.tif", Fixtures.COG_DEFLATE);

        CogListing listing = open(directoryUrl()).list(NO_BOUND, 2);

        assertThat(listing.byId()).hasSize(2);
        assertThat(listing.complete()).isFalse();
    }

    static Stream<Arguments> globsOverRejectedEntries() {
        return Stream.of(
                Arguments.of(List.of("a.txt", "b.txt", "c.txt", "d.txt"), "e.tif", "*.tif"),
                Arguments.of(List.of("x/1.txt", "x/2.txt"), "y/3.tif", "**/*.tif"));
    }

    // The entries rejected by the pattern count as examined: a bound short by one leaves the listing incomplete.
    @ParameterizedTest
    @MethodSource("globsOverRejectedEntries")
    void globCountsRejectedEntries(List<String> rejectedKeys, String tiffKey, String glob) throws IOException {
        for (String key : rejectedKeys) {
            Path rejected = folder.resolve(key);
            Files.createDirectories(rejected.getParent());
            Files.writeString(rejected, "not a raster");
        }
        FixtureFolder.put(folder, tiffKey, Fixtures.COG_DEFLATE);
        int objectCount = rejectedKeys.size() + 1;
        open(globUrl(glob));

        CogListing oneShort = collection.list(objectCount - 1, NO_BOUND);
        CogListing allExamined = collection.list(objectCount, NO_BOUND);

        assertThat(oneShort.complete()).as("one object left to examine").isFalse();
        assertThat(allExamined.complete()).isTrue();
        assertThat(allExamined.byId().keySet()).containsExactly(tiffKey);
    }

    @Test
    void globSkipsObjectsBelowSubfolders() throws IOException {
        FixtureFolder.put(folder, "a.tif", Fixtures.COG_DEFLATE);
        Files.createDirectories(folder.resolve("sub"));
        Files.writeString(folder.resolve("sub/1.txt"), "not a raster");
        Files.writeString(folder.resolve("sub/2.txt"), "not a raster");

        CogListing listing = open(globUrl("*.tif")).list(2, NO_BOUND);

        assertThat(listing.complete())
                .as("two entries in the folder, a.tif and sub/")
                .isTrue();
        assertThat(listing.byId().keySet()).containsExactly("a.tif");
    }

    @Test
    void folderListingKeepsThreeFolders() throws IOException {
        for (String year : List.of("2021", "2022", "2023", "2024")) {
            FixtureFolder.put(folder, year + "/scene.tif", Fixtures.COG_DEFLATE);
        }

        CogListing listing = open(directoryUrl()).list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId()).isEmpty();
        assertThat(listing.complete()).isTrue();
        assertThat(listing.folders()).hasSize(3).isSubsetOf("2021/", "2022/", "2023/", "2024/");
    }

    @Test
    void globListingKeepsNoFolders() throws IOException {
        FixtureFolder.put(folder, "2024/scene.tif", Fixtures.COG_DEFLATE);

        CogListing listing = open(globUrl("*.tiff")).list(NO_BOUND, NO_BOUND);

        assertThat(listing.byId()).isEmpty();
        assertThat(listing.folders()).isEmpty();
    }

    @Test
    void findReturnsTheItemOfAnId() throws IOException {
        Path file = FixtureFolder.put(folder, "2024/scene.tif", Fixtures.COG_DEFLATE);
        openRecording(globUrl("**/*.tif"));

        Optional<CogCollection.Item> found = collection.find("2024/scene.tif");

        assertThat(found).isPresent();
        CogCollection.Item item = found.get();
        assertThat(item.id()).isEqualTo("2024/scene.tif");
        assertThat(item.uri()).isEqualTo(folder.toUri() + "2024/scene.tif");
        // One metadata request, for the key of the id.
        verify(storage).stat("2024/scene.tif");
        verify(storage, times(1)).stat(anyString());
        try (RangeReader reader = item.open()) {
            assertThat(reader.size()).hasValue(Files.size(file));
        }
    }

    @Test
    void missingObjectIsNotFound() throws IOException {
        FixtureFolder.put(folder, "scene.tif", Fixtures.COG_DEFLATE);

        Optional<CogCollection.Item> found = open(directoryUrl()).find("other.tif");

        assertThat(found).isEmpty();
    }

    @Test
    void idOutsideThePatternIsNotFound() throws IOException {
        FixtureFolder.put(folder, "other/scene.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(folder, "2024-a/scene.tif", Fixtures.COG_DEFLATE);
        openRecording(globUrl("2024-*/*.tif"));

        Optional<CogCollection.Item> outsideThePattern = collection.find("other/scene.tif");

        assertThat(outsideThePattern).isEmpty();
        verifyNoInteractions(storage);
        Optional<CogCollection.Item> matchingThePattern = collection.find("2024-a/scene.tif");
        assertThat(matchingThePattern).isPresent();
    }

    // A folder lists its direct children: the object of a subfolder is not one of its items.
    @Test
    void nestedIdIsNotFoundInAFolder() throws IOException {
        FixtureFolder.put(folder, "nested/c.tif", Fixtures.COG_DEFLATE);
        openRecording(directoryUrl());

        Optional<CogCollection.Item> found = collection.find("nested/c.tif");

        assertThat(found).isEmpty();
        verifyNoInteractions(storage);
    }

    @Test
    void tiffNamedFolderIsNotFound() throws IOException {
        Files.createDirectories(folder.resolve("folder.tif"));

        Optional<CogCollection.Item> found = open(directoryUrl()).find("folder.tif");

        assertThat(found).isEmpty();
    }

    static Stream<String> idsNoListingProduces() {
        return Stream.of(
                "", ".hidden.tif", "a/.hidden.tif", "../x.tif", "/x.tif", "a//b.tif", "a\\b.tif", "notes.txt", "scene");
    }

    // Each id names an existing file, reachable by a lookup trusting the id.
    @ParameterizedTest
    @MethodSource("idsNoListingProduces")
    void idNoListingProducesIsNotFound(String id) throws IOException {
        Path container = Files.createDirectories(folder.resolve("container"));
        FixtureFolder.put(folder, "x.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(container, "x.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(container, ".hidden.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(container, "a/.hidden.tif", Fixtures.COG_DEFLATE);
        FixtureFolder.put(container, "a/b.tif", Fixtures.COG_DEFLATE);
        Files.writeString(container.resolve("notes.txt"), "not a raster");
        Files.writeString(container.resolve("scene"), "no extension");
        openRecording(container.toUri() + "**/*");

        Optional<CogCollection.Item> found = collection.find(id);

        assertThat(found).isEmpty();
        verifyNoInteractions(storage);
    }

    @Test
    void mixedCaseExtensionIsListed() throws IOException {
        FixtureFolder.put(folder, "scene.TiF", Fixtures.COG_DEFLATE);
        open(directoryUrl());

        CogListing listing = collection.list(NO_BOUND, NO_BOUND);
        Optional<CogCollection.Item> found = collection.find("scene.TiF");

        assertThat(listing.byId().keySet()).containsExactly("scene.TiF");
        assertThat(found).map(CogCollection.Item::id).contains("scene.TiF");
    }

    static Stream<Arguments> boundsBelowOne() {
        return Stream.of(Arguments.of(0, 1, "maxEntries"), Arguments.of(1, 0, "maxItems"), Arguments.of(-1, 1, "maxEntries"));
    }

    @ParameterizedTest
    @MethodSource("boundsBelowOne")
    void boundsBelowOneAreRejected(int maxEntries, int maxItems, String rejectedBound) throws IOException {
        open(directoryUrl());

        assertThatThrownBy(() -> collection.list(maxEntries, maxItems))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(rejectedBound);
    }

    @Test
    void lookupFailureNamesTheScope() throws IOException {
        FixtureFolder.put(folder, "scene.tif", Fixtures.COG_DEFLATE);
        CogCollection closed = open(directoryUrl());
        closed.close();

        assertThatThrownBy(() -> closed.find("scene.tif"))
                .isInstanceOf(IOException.class)
                .hasMessageStartingWith(
                        "cannot look up scene.tif among the objects directly under " + folder.toUri() + ": ")
                .hasMessageContaining("closed");
    }

    private CogCollection open(String url) throws IOException {
        Properties noProvider = new Properties();
        collection = CogCollection.open(locationOf(url), noProvider);
        return collection;
    }

    /** Opens the collection of {@code url} over a storage recording the requests made to it. */
    private void openRecording(String url) {
        CogLocation.Collection location = locationOf(url);
        storage = spy(StorageFactory.open(location.container(), new Properties()));
        collection = new StorageCogCollection(location, storage);
    }

    /** Opens the collection of a bucket prefix over a storage listing {@code entries} as its direct children. */
    private void openListing(StorageEntry... entries) {
        storage = mock(Storage.class);
        when(storage.list("")).thenAnswer(listing -> Stream.of(entries));
        collection = new StorageCogCollection(locationOf("s3://bucket/prefix/"), storage);
    }

    /** Opens the collection of a glob crossing folders over a storage walking {@code entries}. */
    private void openGlobListing(StorageEntry... entries) {
        storage = mock(Storage.class);
        when(storage.list(anyString())).thenAnswer(listing -> Stream.of(entries));
        collection = new StorageCogCollection(locationOf("s3://bucket/prefix/**/*.tif"), storage);
    }

    private static StorageEntry.File file(String key) {
        return new StorageEntry.File(
                key, 1L, Instant.EPOCH, Optional.empty(), Optional.empty(), Optional.empty(), Map.of());
    }

    private static CogLocation.Collection locationOf(String url) {
        return (CogLocation.Collection) CogLocation.parse(url, new Properties());
    }

    private SortedMap<String, CogCollection.Item> listAll(String url) throws IOException {
        return open(url).list(NO_BOUND, NO_BOUND).byId();
    }

    /**
     * The test folder as a directory URL, ending with the slash added by {@code Path.toUri()} for an existing folder.
     */
    private String directoryUrl() {
        return folder.toUri().toString();
    }

    private String globUrl(String glob) {
        return folder.toUri() + glob;
    }
}
