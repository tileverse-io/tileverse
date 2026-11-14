/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeRequest;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * The blocks of a file read while walking its directories: small reads fetch whole blocks and are served from them
 * afterwards, batched reads outside the fetched blocks reach the file as they are.
 */
class HeaderBlocksTest {

    private static final int BLOCK = HeaderBlocks.BLOCK_SIZE;

    private final byte[] file = randomBytes(3 * BLOCK + 500);

    private final CountingRangeReader counting = new CountingRangeReader(new ByteArrayRangeReader(file));

    private final HeaderBlocks blocks = new HeaderBlocks(counting);

    @Test
    void aSmallReadFetchesItsBlock() {
        ByteBuffer read = blocks.readRange(0, 16);
        read.flip();

        assertThat(counting.recorded()).containsExactly(new long[] {0, BLOCK});
        assertThat(bytesOf(read)).isEqualTo(Arrays.copyOfRange(file, 0, 16));
    }

    @Test
    void readsInAFetchedBlockCostNothing() {
        blocks.readRange(0, 16);

        ByteBuffer read = blocks.readRange(100, 500);
        read.flip();

        assertThat(counting.calls()).isEqualTo(1);
        assertThat(bytesOf(read)).isEqualTo(Arrays.copyOfRange(file, 100, 600));
    }

    @Test
    void aReadAcrossBlocksFetchesEach() {
        ByteBuffer read = blocks.readRange(BLOCK - 6, 20);
        read.flip();

        assertThat(counting.recorded()).containsExactly(new long[] {0, BLOCK}, new long[] {BLOCK, BLOCK});
        assertThat(bytesOf(read)).isEqualTo(Arrays.copyOfRange(file, BLOCK - 6, BLOCK + 14));
    }

    @Test
    void batchedReadsInFetchedBlocksCostNothing() {
        blocks.readRange(0, 16);
        List<RangeRequest> requests = List.of(request(100, 8), request(2000, 8));

        BatchReadResult result = blocks.readRanges(requests);

        assertThat(counting.calls()).isEqualTo(1);
        assertThat(result.bytesRead(0)).isEqualTo(8);
        assertThat(result.bytesRead(1)).isEqualTo(8);
        assertThat(bytesOf(requests.get(1))).isEqualTo(Arrays.copyOfRange(file, 2000, 2008));
    }

    // the first tile offsets of a large index lie megabytes apart: a batch for them must not turn into blocks
    @Test
    void batchedReadsOutsideAreForwardedAsTheyAre() {
        List<RangeRequest> requests = List.of(request(2 * BLOCK + 10, 8), request(3 * BLOCK + 20, 8));

        blocks.readRanges(requests);

        assertThat(counting.calls()).isEqualTo(1);
        assertThat(counting.recorded()).containsExactly(new long[] {2 * BLOCK + 10, 8}, new long[] {3 * BLOCK + 20, 8});
        assertThat(bytesOf(requests.get(0))).isEqualTo(Arrays.copyOfRange(file, 2 * BLOCK + 10, 2 * BLOCK + 18));
    }

    @Test
    void aMixedBatchForwardsOnlyTheMisses() {
        blocks.readRange(0, 16);
        List<RangeRequest> requests = List.of(request(100, 8), request(2 * BLOCK + 10, 8), request(200, 4));

        BatchReadResult result = blocks.readRanges(requests);

        assertThat(counting.calls()).isEqualTo(2);
        assertThat(counting.rangesPerCall().get(1)).isEqualTo(1);
        assertThat(result.bytesRead(0)).isEqualTo(8);
        assertThat(result.bytesRead(1)).isEqualTo(8);
        assertThat(result.bytesRead(2)).isEqualTo(4);
        assertThat(bytesOf(requests.get(0))).isEqualTo(Arrays.copyOfRange(file, 100, 108));
        assertThat(bytesOf(requests.get(1))).isEqualTo(Arrays.copyOfRange(file, 2 * BLOCK + 10, 2 * BLOCK + 18));
        assertThat(bytesOf(requests.get(2))).isEqualTo(Arrays.copyOfRange(file, 200, 204));
    }

    @Test
    void theLastBlockIsShort() {
        ByteBuffer read = blocks.readRange(3 * BLOCK + 490, 20);
        read.flip();

        assertThat(counting.recorded()).containsExactly(new long[] {3 * BLOCK, BLOCK});
        assertThat(read.remaining()).isEqualTo(10);
        assertThat(bytesOf(read)).isEqualTo(Arrays.copyOfRange(file, 3 * BLOCK + 490, 3 * BLOCK + 500));
    }

    @Test
    void aReadPastTheEndReadsNothing() {
        ByteBuffer read = blocks.readRange(5 * BLOCK, 20);
        read.flip();

        assertThat(read.remaining()).isZero();
    }

    @Test
    void bufferedTellsWhatIsInMemory() {
        blocks.readRange(0, 16);

        Optional<ByteBuffer> inside = blocks.buffered(10, 100);
        Optional<ByteBuffer> outside = blocks.buffered(BLOCK + 10, 10);
        Optional<ByteBuffer> acrossAnUnfetchedBlock = blocks.buffered(BLOCK - 6, 20);

        assertThat(inside)
                .hasValueSatisfying(bytes -> assertThat(bytesOf(bytes)).isEqualTo(Arrays.copyOfRange(file, 10, 110)));
        assertThat(outside).isEmpty();
        assertThat(acrossAnUnfetchedBlock).isEmpty();
        assertThat(counting.calls()).as("telling reads nothing").isEqualTo(1);
    }

    @Test
    void identityAndSizeAreTheFiles() {
        assertThat(blocks.getSourceIdentifier()).isEqualTo(counting.getSourceIdentifier());
        assertThat(blocks.size()).hasValue(file.length);
    }

    private static RangeRequest request(long offset, int length) {
        return RangeRequest.of(offset, length, ByteBuffer.allocate(length));
    }

    private static byte[] bytesOf(RangeRequest request) {
        return request.target().array();
    }

    private static byte[] bytesOf(ByteBuffer buffer) {
        byte[] bytes = new byte[buffer.remaining()];
        buffer.get(buffer.position(), bytes);
        return bytes;
    }

    private static byte[] randomBytes(int length) {
        byte[] bytes = new byte[length];
        new Random(7).nextBytes(bytes);
        return bytes;
    }
}
