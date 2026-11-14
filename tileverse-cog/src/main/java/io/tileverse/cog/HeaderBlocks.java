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
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * The blocks of a file read while walking its directories, kept in memory for the walk.
 *
 * <p>The walk reads a few bytes at a time: the header, the ghost area, the count and the table of each directory. Each
 * such read fetches the {@value #BLOCK_SIZE} byte block holding it, once, and the later reads inside that block cost
 * nothing. GDAL writes the header, the ghost area and the directories in the first kilobytes of a file: one block read
 * covers them all.
 *
 * <p>A batched read is served from the fetched blocks where it can be, and its other ranges reach the file as they are,
 * in one call. The first tile offsets of a large index lie megabytes apart, and a block for each would read megabytes
 * for a few bytes.
 *
 * <p>Not thread safe: one instance serves one walk. Closing drops the blocks and leaves the file open, as the stack
 * owns the file.
 */
final class HeaderBlocks implements RangeReader {

    static final int BLOCK_SIZE = 64 * 1024;

    private final RangeReader file;

    /** The fetched blocks by block number. The block holding the end of the file is short. */
    private final Map<Long, byte[]> blocks = new HashMap<>();

    HeaderBlocks(RangeReader file) {
        this.file = requireNonNull(file, "file cannot be null");
    }

    /** Fetches the blocks holding the range, those not fetched yet, and copies the bytes from them. */
    @Override
    public int readRange(long offset, int length, ByteBuffer target) {
        requireValid(offset, length, target);
        long position = offset;
        long end = offset + length;
        int copied = 0;
        while (position < end) {
            byte[] block = blockHolding(position);
            int inBlock = Math.toIntExact(position - blockStart(position));
            int available = block.length - inBlock;
            if (available <= 0) {
                break;
            }
            int toCopy = (int) Math.min(available, end - position);
            target.put(block, inBlock, toCopy);
            position += toCopy;
            copied += toCopy;
        }
        return copied;
    }

    /**
     * Serves the ranges lying in fetched blocks from memory, and reads the others from the file in one call, as they
     * are.
     */
    @Override
    public BatchReadResult readRanges(List<RangeRequest> requests) {
        RangeRequest.validate(requests);
        int[] bytesRead = new int[requests.size()];
        long bytesFromBlocks = 0;
        List<Integer> forwardedIndexes = new ArrayList<>();
        List<RangeRequest> forwarded = new ArrayList<>();
        for (int index = 0; index < requests.size(); index++) {
            RangeRequest request = requests.get(index);
            ByteRange range = request.range();
            Optional<ByteBuffer> held = buffered(range.offset(), range.length());
            if (held.isPresent()) {
                request.target().put(held.get());
                bytesRead[index] = range.length();
                bytesFromBlocks += range.length();
            } else {
                forwardedIndexes.add(index);
                forwarded.add(request);
            }
        }
        if (forwarded.isEmpty()) {
            return BatchReadResult.of(requests, bytesRead, 0, 0, bytesFromBlocks);
        }
        BatchReadResult below = file.readRanges(forwarded);
        for (int position = 0; position < forwarded.size(); position++) {
            bytesRead[forwardedIndexes.get(position)] = below.bytesRead(position);
        }
        long bytesFromCache = bytesFromBlocks + below.bytesFromCache();
        return BatchReadResult.of(requests, bytesRead, below.fetches(), below.bytesTransferred(), bytesFromCache);
    }

    /**
     * The bytes of a range when the fetched blocks hold all of it, reading nothing.
     *
     * @param offset the start of the range
     * @param length the length of the range
     * @return a copy of the bytes, or empty if part of the range lies in a block not fetched or past the end of the
     *     file
     */
    Optional<ByteBuffer> buffered(long offset, int length) {
        byte[] bytes = new byte[length];
        long position = offset;
        long end = offset + length;
        while (position < end) {
            byte[] block = blocks.get(blockNumber(position));
            if (block == null) {
                return Optional.empty();
            }
            int inBlock = Math.toIntExact(position - blockStart(position));
            int available = block.length - inBlock;
            if (available <= 0) {
                return Optional.empty();
            }
            int toCopy = (int) Math.min(available, end - position);
            System.arraycopy(block, inBlock, bytes, (int) (position - offset), toCopy);
            position += toCopy;
        }
        return Optional.of(ByteBuffer.wrap(bytes));
    }

    @Override
    public OptionalLong size() {
        return file.size();
    }

    @Override
    public String getSourceIdentifier() {
        return file.getSourceIdentifier();
    }

    @Override
    public Optional<String> version() {
        return file.version();
    }

    /** Drops the blocks. The file stays open: the stack owns it. */
    @Override
    public void close() throws IOException {
        blocks.clear();
    }

    private byte[] blockHolding(long position) {
        return blocks.computeIfAbsent(blockNumber(position), this::fetchBlock);
    }

    /** Reads one whole block. The block holding the end of the file comes back short, and one past it empty. */
    private byte[] fetchBlock(long blockNumber) {
        ByteBuffer buffer = ByteBuffer.allocate(BLOCK_SIZE);
        int read = file.readRange(blockNumber * BLOCK_SIZE, BLOCK_SIZE, buffer);
        return Arrays.copyOf(buffer.array(), read);
    }

    private static long blockNumber(long position) {
        return position / BLOCK_SIZE;
    }

    private static long blockStart(long position) {
        return blockNumber(position) * BLOCK_SIZE;
    }

    private static void requireValid(long offset, int length, ByteBuffer target) {
        if (offset < 0) {
            throw new IllegalArgumentException("Offset cannot be negative");
        }
        if (length < 0) {
            throw new IllegalArgumentException("Length cannot be negative");
        }
        requireNonNull(target, "Target buffer cannot be null");
        if (target.remaining() < length) {
            throw new IllegalArgumentException(
                    "Target buffer has insufficient remaining capacity: " + target.remaining() + " < " + length);
        }
    }
}
