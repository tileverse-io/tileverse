/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.cache.Cache;
import io.tileverse.cache.CacheManager;
import io.tileverse.cache.CachePool;
import io.tileverse.cache.PoolCache;
import java.io.IOException;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Isolated;

/** The two partitions of the shared metadata pool holding the directories and the tile indexes of COGs. */
@Isolated("clearAll() empties the caches read by the reopen tests of other classes")
class CogCachesTest {

    /** Numbers the identities of this test, apart from those of the other tests sharing the pool. */
    private static final AtomicLong SEQUENCE = new AtomicLong();

    private static final TileIndex.ChunkKey A_CHUNK = new TileIndex.ChunkKey(1000, 0);

    @Test
    void bothPartitionsLiveInTheMetadataPool() {
        CogCaches.layouts();
        CogCaches.tileIndexOf(newIdentity());

        PoolCache pool = CacheManager.getDefault().getCache(CachePool.METADATA.cacheName(), () -> {
            throw new AssertionError("the metadata pool exists once a partition is registered");
        });

        assertThat(pool.partitionNames()).contains(CogCaches.LAYOUT_PARTITION, CogCaches.TILE_INDEX_PARTITION);
    }

    @Test
    void clearAllDropsTheEntries() {
        Cache<TileIndex.ChunkKey, long[]> chunks = CogCaches.tileIndexOf(newIdentity());
        chunks.get(A_CHUNK, key -> new long[] {1});

        CogCaches.clearAll();

        assertThat(chunks.getIfPresent(A_CHUNK)).isNull();
    }

    @Test
    void twoSourcesKeepTheirChunksApart() {
        Cache<TileIndex.ChunkKey, long[]> one = CogCaches.tileIndexOf(newIdentity());
        Cache<TileIndex.ChunkKey, long[]> other = CogCaches.tileIndexOf(newIdentity());

        one.get(A_CHUNK, key -> new long[] {1});

        assertThat(other.getIfPresent(A_CHUNK)).isNull();
        assertThat(one.getIfPresent(A_CHUNK)).containsExactly(1);
    }

    @Test
    void aLayoutWeighsAtLeastItsValues() throws IOException {
        byte[] file = TiffDecoding.fixtureBytes(Fixtures.COG_DEFLATE);
        CogLayout layout = CogLayout.open(new ByteArrayRangeReader(file));
        long valueBytes = layout.allIfds().stream()
                .flatMap(ifd -> ifd.table().entries().stream())
                .filter(IfdEntry::hasValue)
                .mapToLong(entry -> entry.value().length)
                .sum();

        assertThat(CogCaches.weigh(layout)).isGreaterThan((int) valueBytes);
    }

    @Test
    void theIdentityOfAReaderIsItsContentAndSize() {
        ByteArrayRangeReader reader = new ByteArrayRangeReader(new byte[123]);

        SourceIdentity identity = SourceIdentity.of(reader);

        assertThat(identity.contentIdentifier()).isEqualTo(reader.contentIdentifier());
        assertThat(identity.size()).isEqualTo(123);
        assertThat(identity.key()).contains(reader.contentIdentifier()).contains("123");
    }

    private static SourceIdentity newIdentity() {
        return new SourceIdentity("mem:caches-test/" + SEQUENCE.incrementAndGet(), 10);
    }
}
