/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import io.tileverse.cache.Cache;
import io.tileverse.cache.CacheManager;
import io.tileverse.cache.CachePool;
import io.tileverse.cache.PartitionSpec;
import java.time.Duration;

/**
 * The process-wide caches of the directories and tile indexes of the COG files read. They are two partitions of the
 * metadata pool of the shared tileverse {@link CacheManager}, keyed by the {@link SourceIdentity identity} of the
 * object.
 *
 * <p>The partition {@value #LAYOUT_PARTITION} holds the {@link CogLayout} of each object: its directories with their
 * tag values. A reader opening an object with a cached layout reads nothing from the file. The partition
 * {@value #TILE_INDEX_PARTITION} holds the decoded chunks of the tile index arrays, in a sub-cache per object. Rows of
 * tiles read once are located from memory afterwards, by the same reader or by the next reader of the same object.
 *
 * <p>Both partitions draw on the budget of the metadata pool, shared with the Parquet footers and the PMTiles
 * directories of the process. The budget is set with {@code io.tileverse.cache.metadata.max-size}, 10% of the heap
 * unless set. An entry unused for thirty minutes expires. The byte ranges of the tiles are not kept here: the storage
 * caches them in the data pool when the storage parameters enable {@code storage.caching.enabled}.
 */
public final class CogCaches {

    static final String LAYOUT_PARTITION = "tileverse-cog-layout";

    static final String TILE_INDEX_PARTITION = "tileverse-cog-tile-index";

    private static final Duration EXPIRE_AFTER_ACCESS = Duration.ofMinutes(30);

    /** Charged to a layout on top of its directories: the header, the ghost area and the lists around them. */
    private static final int LAYOUT_OVERHEAD_BYTES = 512;

    /** Charged to each directory on top of its entries: the record, its table and the array references. */
    private static final int IFD_OVERHEAD_BYTES = 128;

    /** One entry record and the header of its value array. */
    private static final int ENTRY_OVERHEAD_BYTES = 72;

    /** The key of a chunk and the header of its array. */
    private static final int CHUNK_OVERHEAD_BYTES = 64;

    /**
     * A constant: the pool compares the spec of a partition registered again by equality, and its weigher by identity.
     */
    private static final PartitionSpec<SourceIdentity, CogLayout> LAYOUTS =
            new PartitionSpec<>((identity, layout) -> weigh(layout), EXPIRE_AFTER_ACCESS);

    /** A constant, as the spec of the layouts is. */
    private static final PartitionSpec<TileIndex.ChunkKey, long[]> TILE_INDEX =
            new PartitionSpec<>((key, chunk) -> CHUNK_OVERHEAD_BYTES + Long.BYTES * chunk.length, EXPIRE_AFTER_ACCESS);

    private CogCaches() {}

    /**
     * Empties the caches registered with the shared tileverse {@link CacheManager}, in both of its pools. The metadata
     * pool loses the layouts and the tile index chunks of this reader, along with the indexes of the other tileverse
     * formats. The data pool loses its byte ranges. The effect is process-wide. A reader opened afterwards walks its
     * file again.
     *
     * <p>The method exists for host lifecycle hooks resetting a running process without restarting it. Both pools have
     * to go because a storage may report no version for its objects. An object rewritten under the same name would then
     * keep serving its old directories, and its old bytes from the data pool.
     */
    public static void clearAll() {
        CacheManager.getDefault().invalidateAll();
    }

    /** The layouts of the process, by the identity of their object. */
    static Cache<SourceIdentity, CogLayout> layouts() {
        return CacheManager.getDefault().partition(CachePool.METADATA, LAYOUT_PARTITION, LAYOUTS);
    }

    /** The tile index chunks of one object. */
    static Cache<TileIndex.ChunkKey, long[]> tileIndexOf(SourceIdentity source) {
        Cache<TileIndex.ChunkKey, long[]> partition =
                CacheManager.getDefault().partition(CachePool.METADATA, TILE_INDEX_PARTITION, TILE_INDEX);
        return partition.subCache(source.key());
    }

    /** The weight of a layout in the budget of the pool: its directories, their entries and the values loaded. */
    static int weigh(CogLayout layout) {
        long weight = LAYOUT_OVERHEAD_BYTES;
        for (CogIfd ifd : layout.allIfds()) {
            weight += IFD_OVERHEAD_BYTES + weighInline(ifd.tileOffsets()) + weighInline(ifd.tileByteCounts());
            for (IfdEntry entry : ifd.table().entries()) {
                weight += ENTRY_OVERHEAD_BYTES;
                if (entry.hasValue()) {
                    weight += entry.value().length;
                }
            }
        }
        return (int) Math.min(weight, Integer.MAX_VALUE);
    }

    private static long weighInline(CogIfd.ArrayRef array) {
        if (array.inline() == null) {
            return 0;
        }
        return (long) Long.BYTES * array.inline().length;
    }
}
