/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static java.util.Objects.requireNonNull;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;

/**
 * Tiles fetched together, in one batched read, the first time a decode needs one of them, then served from memory.
 *
 * <p>The streams of windows built together share one batch: a window and the same window of its mask fetch their tiles
 * in one round trip. Thread safe, as such streams may decode on different threads.
 */
final class TileBatch {

    private final RangeReader stack;
    private final List<ByteRange> tiles;

    /** The bytes of each tile, null until the first request. Guarded by this. */
    private Map<ByteRange, byte[]> fetched;

    /**
     * Creates a batch of {@code tiles}, fetched through {@code stack} on first use.
     *
     * @param stack the reader stack of the source file
     * @param tiles the source byte ranges of the tiles; a range listed twice is fetched once
     */
    TileBatch(RangeReader stack, List<ByteRange> tiles) {
        this.stack = requireNonNull(stack, "stack cannot be null");
        this.tiles = List.copyOf(new LinkedHashSet<>(requireNonNull(tiles, "tiles cannot be null")));
    }

    /**
     * The bytes of one tile of the batch. The first call fetches all of them.
     *
     * @param tile one of the tiles of the batch
     * @return the tile's bytes, null if the batch does not hold the tile
     * @throws IOException if the end of the file cuts a tile short
     */
    synchronized byte[] bytesOf(ByteRange tile) throws IOException {
        if (fetched == null) {
            fetched = fetchAll();
        }
        return fetched.get(tile);
    }

    private Map<ByteRange, byte[]> fetchAll() throws IOException {
        Map<ByteRange, byte[]> bytes = new HashMap<>();
        List<RangeRequest> requests = new ArrayList<>(tiles.size());
        for (ByteRange tile : tiles) {
            byte[] data = new byte[tile.length()];
            bytes.put(tile, data);
            requests.add(RangeRequest.of(tile.offset(), tile.length(), ByteBuffer.wrap(data)));
        }
        BatchReadResult read = stack.readRanges(requests);
        requireCompleteTiles(read);
        return bytes;
    }

    private void requireCompleteTiles(BatchReadResult read) throws IOException {
        for (int tile = 0; tile < read.requests(); tile++) {
            ByteRange range = tiles.get(tile);
            int bytesRead = read.bytesRead(tile);
            if (bytesRead != range.length()) {
                throw new IOException("tile at offset " + range.offset() + " declares " + range.length()
                        + " bytes but only " + bytesRead + " are readable there");
            }
        }
    }
}
