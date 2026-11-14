/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.io.ByteRange;
import java.util.ArrayList;
import java.util.List;

/**
 * Where tiles lie in the file, as declared by the {@code TileOffsets} and {@code TileByteCounts} arrays of their IFD. A
 * tile with no data has a byte count of zero.
 *
 * @param offsets the file offset of each tile
 * @param byteCounts the byte count of each tile, in the order of {@code offsets}
 */
@SuppressWarnings("java:S6218") // never compared or used as a key
record TileLocations(long[] offsets, long[] byteCounts) {

    /**
     * The number of tiles.
     *
     * @return the tile count
     */
    public int count() {
        return offsets.length;
    }

    /**
     * The file byte ranges of the tiles holding data, in tile order.
     *
     * @return the tile byte ranges
     */
    public List<ByteRange> ranges() {
        List<ByteRange> ranges = new ArrayList<>(offsets.length);
        for (int tile = 0; tile < offsets.length; tile++) {
            if (byteCounts[tile] > 0) {
                ranges.add(new ByteRange(offsets[tile], Math.toIntExact(byteCounts[tile])));
            }
        }
        return List.copyOf(ranges);
    }
}
