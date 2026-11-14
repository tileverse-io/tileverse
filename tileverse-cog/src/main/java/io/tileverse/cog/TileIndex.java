/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static java.util.Objects.requireNonNull;

import io.tileverse.cache.Cache;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Looks up where tiles lie in the file, in the {@code TileOffsets} and {@code TileByteCounts} arrays of their IFD.
 *
 * <p>Inline arrays answer from memory. An out-of-line array is read in chunks of {@value #CHUNK_ELEMENTS} elements,
 * decoded once, and kept in the shared metadata cache under the identity of the file. The chunks of a lookup are read
 * together, in batches of at most {@value #MAX_CHUNKS_PER_BATCH}: one round trip for a window, whatever its tile rows.
 * A later lookup of tiles in the same chunks reads nothing, through this index or through another over the same file.
 * One instance serves the IFDs of a file.
 */
final class TileIndex {

    /**
     * The elements of one chunk: 8 KB of offsets in a BigTIFF, a few hundred tiles of a row. Small enough that the
     * index of a huge level enters memory only where it is read, large enough that a window and its neighbours share
     * chunks.
     */
    static final int CHUNK_ELEMENTS = 1024;

    /**
     * The most chunks read by one batch. A batch holds its chunks in memory at once. A lookup needing more chunks, such
     * as a tall window over a wide level, reads them in several batches, one round trip each.
     */
    static final int MAX_CHUNKS_PER_BATCH = 64;

    private final RangeReader reader;
    private final TiffHeader header;
    private final Cache<ChunkKey, long[]> chunks;

    /**
     * Creates a tile index reading through {@code reader}, keeping its chunks in {@code chunks}.
     *
     * @param reader the reader of the file, for the chunks not cached
     * @param header the file header, for the byte order of the elements
     * @param chunks the cache of the decoded chunks of this file
     */
    public TileIndex(RangeReader reader, TiffHeader header, Cache<ChunkKey, long[]> chunks) {
        this.reader = requireNonNull(reader, "reader cannot be null");
        this.header = requireNonNull(header, "header cannot be null");
        this.chunks = requireNonNull(chunks, "chunks cannot be null");
    }

    /**
     * Where the tiles under {@code window} lie in the file.
     *
     * @param window the tiles to look up
     * @return the offset and byte count of each tile, in the order of {@link TileWindow#tileIndices()}
     * @throws CogVerificationException if an array ends past the end of the file
     */
    public TileLocations locate(TileWindow window) {
        return locate(List.of(window)).get(0);
    }

    /**
     * Where the tiles under each of {@code windows} lie in the file. The windows read their chunks together, in the
     * same batches.
     *
     * @param windows the tiles to look up, possibly of different IFDs
     * @return the locations of the tiles of each window, in the order of {@code windows}
     * @throws CogVerificationException if an array ends past the end of the file
     */
    public List<TileLocations> locate(List<TileWindow> windows) {
        List<TileLocations> located = new ArrayList<>(windows.size());
        List<Lookup> pending = new ArrayList<>();
        for (TileWindow window : windows) {
            List<Long> tileIndices = window.tileIndices();
            TileLocations locations = new TileLocations(new long[tileIndices.size()], new long[tileIndices.size()]);
            lookUp(window.ifd().tileOffsets(), tileIndices, locations.offsets()).ifPresent(pending::add);
            lookUp(window.ifd().tileByteCounts(), tileIndices, locations.byteCounts())
                    .ifPresent(pending::add);
            located.add(locations);
        }
        resolve(pending);
        return located;
    }

    /**
     * Decodes and caches the chunks of the index arrays lying in the blocks read while walking the directories, reading
     * nothing. A GDAL file of a few thousand tiles holds its whole index in its first block: the first window then
     * reads its tiles alone.
     *
     * @param layout the layout walked through {@code blocks}
     * @param blocks the blocks read by the walk
     */
    void seed(CogLayout layout, HeaderBlocks blocks) {
        for (CogIfd ifd : layout.allIfds()) {
            seed(ifd.tileOffsets(), blocks);
            seed(ifd.tileByteCounts(), blocks);
        }
    }

    /** The chunks of an array lying in the blocks are a prefix of the array: the seeding stops at the first one out. */
    private void seed(CogIfd.ArrayRef array, HeaderBlocks blocks) {
        if (array.inline() != null) {
            return;
        }
        int chunkCount = chunkCountOf(array);
        for (int chunk = 0; chunk < chunkCount; chunk++) {
            ChunkRange range = ChunkRange.of(array, chunk);
            Optional<ByteBuffer> held = blocks.buffered(range.offset(), range.length());
            if (held.isEmpty()) {
                return;
            }
            long[] decoded = decode(held.get(), array.type(), range.elements());
            chunks.get(range.key(), key -> decoded);
        }
    }

    /**
     * Fills {@code values} with the elements of {@code array} at {@code tileIndices}. An inline array fills them at
     * once. An out-of-line array leaves them to the returned lookup.
     */
    private static Optional<Lookup> lookUp(CogIfd.ArrayRef array, List<Long> tileIndices, long[] values) {
        if (array.inline() != null) {
            copyInline(array.inline(), tileIndices, values);
            return Optional.empty();
        }
        return Optional.of(new Lookup(array, tileIndices, values));
    }

    private static void copyInline(long[] inline, List<Long> tileIndices, long[] values) {
        for (int tile = 0; tile < tileIndices.size(); tile++) {
            values[tile] = inline[Math.toIntExact(tileIndices.get(tile))];
        }
    }

    /** Gathers the chunks of the lookups, reads the ones not cached in batches, and fills the lookups from them. */
    private void resolve(List<Lookup> lookups) {
        Map<ChunkKey, ChunkRange> needed = new LinkedHashMap<>();
        for (Lookup lookup : lookups) {
            lookup.addChunksTo(needed);
        }
        Map<ChunkKey, long[]> resolved = new HashMap<>();
        List<ChunkRange> missing = new ArrayList<>();
        for (ChunkRange range : needed.values()) {
            long[] cached = chunks.getIfPresent(range.key());
            if (cached != null) {
                resolved.put(range.key(), cached);
            } else {
                missing.add(range);
            }
        }
        for (List<ChunkRange> batch : batchesOf(missing)) {
            read(batch, resolved);
        }
        for (Lookup lookup : lookups) {
            lookup.fill(resolved);
        }
    }

    private static List<List<ChunkRange>> batchesOf(List<ChunkRange> ranges) {
        List<List<ChunkRange>> batches = new ArrayList<>();
        for (int start = 0; start < ranges.size(); start += MAX_CHUNKS_PER_BATCH) {
            int end = Math.min(start + MAX_CHUNKS_PER_BATCH, ranges.size());
            batches.add(ranges.subList(start, end));
        }
        return batches;
    }

    /**
     * Reads the chunks of a batch in one call, decodes them, and keeps them: the cache may hold one stored meanwhile.
     */
    private void read(List<ChunkRange> batch, Map<ChunkKey, long[]> resolved) {
        List<byte[]> buffers = new ArrayList<>(batch.size());
        List<RangeRequest> requests = new ArrayList<>(batch.size());
        for (ChunkRange range : batch) {
            byte[] bytes = new byte[range.length()];
            buffers.add(bytes);
            requests.add(RangeRequest.of(range.offset(), range.length(), ByteBuffer.wrap(bytes)));
        }
        BatchReadResult result = reader.readRanges(requests);
        for (int chunk = 0; chunk < batch.size(); chunk++) {
            ChunkRange range = batch.get(chunk);
            range.requireComplete(result.bytesRead(chunk));
            long[] decoded = decode(ByteBuffer.wrap(buffers.get(chunk)), range.type(), range.elements());
            long[] stored = chunks.get(range.key(), key -> decoded);
            resolved.put(range.key(), stored);
        }
    }

    private long[] decode(ByteBuffer bytes, int type, int elements) {
        ByteBuffer ordered = bytes.order(header.byteOrder());
        long[] decoded = new long[elements];
        for (int element = 0; element < elements; element++) {
            decoded[element] = TiffTag.readElement(ordered, type);
        }
        return decoded;
    }

    private static int chunkCountOf(CogIfd.ArrayRef array) {
        return Math.toIntExact((array.count() + CHUNK_ELEMENTS - 1) / CHUNK_ELEMENTS);
    }

    /**
     * One chunk of an index array in the cache.
     *
     * @param arrayPosition the file offset of the array, which tells the arrays of a file apart
     * @param chunk the number of the chunk within the array
     */
    record ChunkKey(long arrayPosition, int chunk) {}

    /**
     * The file range of a chunk of an out-of-line array.
     *
     * @param key the key of the chunk
     * @param type the element type of the array
     * @param offset the file offset of the chunk
     * @param elements the elements of the chunk: {@value #CHUNK_ELEMENTS}, fewer for the last chunk of the array
     */
    private record ChunkRange(ChunkKey key, int type, long offset, int elements) {

        static ChunkRange of(CogIfd.ArrayRef array, int chunk) {
            long firstElement = (long) chunk * CHUNK_ELEMENTS;
            int elements = (int) Math.min(CHUNK_ELEMENTS, array.count() - firstElement);
            long offset = array.position() + firstElement * TiffTag.typeSize(array.type());
            return new ChunkRange(new ChunkKey(array.position(), chunk), array.type(), offset, elements);
        }

        int length() {
            return elements * TiffTag.typeSize(type);
        }

        void requireComplete(int bytesRead) {
            if (bytesRead != length()) {
                throw new CogVerificationException("the tile index array at offset " + key.arrayPosition()
                        + " ends past the end of the file: only " + bytesRead + " of the " + length()
                        + " bytes at offset " + offset + " are readable");
            }
        }
    }

    /**
     * The elements of an out-of-line array to look up for one window.
     *
     * @param array the array holding the elements
     * @param tileIndices the elements to look up, as tile indices
     * @param values the slots receiving them, in the order of {@code tileIndices}
     */
    @SuppressWarnings("java:S6218") // never compared or used as a key
    private record Lookup(CogIfd.ArrayRef array, List<Long> tileIndices, long[] values) {

        void addChunksTo(Map<ChunkKey, ChunkRange> needed) {
            for (long tileIndex : tileIndices) {
                int chunk = chunkOf(tileIndex);
                needed.computeIfAbsent(new ChunkKey(array.position(), chunk), key -> ChunkRange.of(array, chunk));
            }
        }

        void fill(Map<ChunkKey, long[]> resolved) {
            for (int tile = 0; tile < tileIndices.size(); tile++) {
                long tileIndex = tileIndices.get(tile);
                long[] chunk = resolved.get(new ChunkKey(array.position(), chunkOf(tileIndex)));
                values[tile] = chunk[(int) (tileIndex % CHUNK_ELEMENTS)];
            }
        }

        private static int chunkOf(long tileIndex) {
            return (int) (tileIndex / CHUNK_ELEMENTS);
        }
    }
}
