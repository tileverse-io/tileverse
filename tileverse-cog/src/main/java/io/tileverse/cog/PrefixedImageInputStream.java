/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static java.util.Objects.requireNonNull;

import io.tileverse.io.ByteRange;
import io.tileverse.storage.RangeReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.List;
import java.util.OptionalLong;
import javax.imageio.stream.ImageInputStreamImpl;

/**
 * Presents a {@link SyntheticTiff} prefix followed by the source file as one seekable stream, read by a stock TIFF
 * decoder as a single file.
 *
 * <p>Positions below the prefix length come from the prefix. Positions past it are source offsets shifted by that
 * length, the same shift applied by {@link SyntheticTiff} to the tile offsets of its directory.
 *
 * <p>The tile ranges of the decode come from a {@link TileBatch}: fetched together, in one batched read, the first time
 * any of them is touched, and served from memory afterwards. A decoder may read a tile in pieces, as the JPEG path does
 * to check the start-of-image marker before reading the rest, and each piece would otherwise be a request against
 * remote storage. Reads outside those ranges go straight to the reader stack.
 *
 * <p>Not thread safe: one instance serves one decode. Closing it lets go of the fetched bytes and leaves the reader
 * stack open.
 */
final class PrefixedImageInputStream extends ImageInputStreamImpl {

    private final byte[] prefix;
    private final RangeReader stack;
    private final List<ByteRange> tileRanges;

    /** The batch holding the tile ranges, null once the stream is closed. */
    private TileBatch batch;

    /**
     * Opens a stream over a view that reads no tile data, such as a {@link SyntheticTiff#metadataView}.
     *
     * @param prefix the synthetic header and directory bytes
     * @param stack the reader stack for the source file
     */
    public PrefixedImageInputStream(byte[] prefix, RangeReader stack) {
        this(prefix, stack, List.of());
    }

    /**
     * Opens a stream over a decode view, fetching {@code tileRanges} together on first use.
     *
     * @param prefix the synthetic header and directory bytes
     * @param stack the reader stack for the source file
     * @param tileRanges the source byte ranges to be read by the decode, normally {@link SyntheticTiff#tileRanges()}
     */
    public PrefixedImageInputStream(byte[] prefix, RangeReader stack, List<ByteRange> tileRanges) {
        this(prefix, stack, tileRanges, new TileBatch(stack, tileRanges));
    }

    /**
     * Opens a stream over a decode view, reading {@code tileRanges} from {@code batch}, a batch possibly shared with
     * the streams of other windows.
     *
     * @param prefix the synthetic header and directory bytes
     * @param stack the reader stack for the source file
     * @param tileRanges the source byte ranges to be read by the decode, normally {@link SyntheticTiff#tileRanges()}
     * @param batch the batch holding {@code tileRanges}
     */
    public PrefixedImageInputStream(byte[] prefix, RangeReader stack, List<ByteRange> tileRanges, TileBatch batch) {
        this.prefix = requireNonNull(prefix, "prefix cannot be null");
        this.stack = requireNonNull(stack, "stack cannot be null");
        this.tileRanges = List.copyOf(requireNonNull(tileRanges, "tileRanges cannot be null"));
        this.batch = requireNonNull(batch, "batch cannot be null");
    }

    @Override
    public int read() throws IOException {
        checkClosed();
        bitOffset = 0;
        if (streamPos < prefix.length) {
            int value = prefix[(int) streamPos] & 0xFF;
            streamPos++;
            return value;
        }
        byte[] single = new byte[1];
        if (readFromSource(single, 0, 1) <= 0) {
            return -1;
        }
        streamPos++;
        return single[0] & 0xFF;
    }

    @Override
    public int read(byte[] buffer, int offset, int length) throws IOException {
        checkClosed();
        bitOffset = 0;
        if (length == 0) {
            return 0;
        }
        int read = copyFromPrefix(buffer, offset, length);
        if (read < length) {
            int fromSource = readFromSource(buffer, offset + read, length - read);
            if (fromSource > 0) {
                streamPos += fromSource;
                read += fromSource;
            }
        }
        return read == 0 ? -1 : read;
    }

    @Override
    public long length() {
        OptionalLong sourceLength = stack.size();
        return sourceLength.isPresent() ? prefix.length + sourceLength.getAsLong() : -1L;
    }

    @Override
    public void close() throws IOException {
        batch = null;
        super.close();
    }

    private int copyFromPrefix(byte[] buffer, int offset, int length) {
        if (streamPos >= prefix.length) {
            return 0;
        }
        int available = (int) Math.min(length, prefix.length - streamPos);
        System.arraycopy(prefix, (int) streamPos, buffer, offset, available);
        streamPos += available;
        return available;
    }

    private int readFromSource(byte[] buffer, int offset, int length) throws IOException {
        long sourceOffset = streamPos - prefix.length;
        int tile = indexOfTileHolding(sourceOffset, length);
        if (tile < 0) {
            return stack.readRange(sourceOffset, length, ByteBuffer.wrap(buffer, offset, length));
        }
        return copyFromTile(tile, sourceOffset, buffer, offset, length);
    }

    private int indexOfTileHolding(long sourceOffset, int length) {
        for (int tile = 0; tile < tileRanges.size(); tile++) {
            ByteRange range = tileRanges.get(tile);
            boolean insideTile = sourceOffset >= range.offset() && sourceOffset + length <= range.end();
            if (insideTile) {
                return tile;
            }
        }
        return -1;
    }

    private int copyFromTile(int tile, long sourceOffset, byte[] buffer, int offset, int length) throws IOException {
        ByteRange range = tileRanges.get(tile);
        byte[] tileData = batch.bytesOf(range);
        int withinTile = Math.toIntExact(sourceOffset - range.offset());
        System.arraycopy(tileData, withinTile, buffer, offset, length);
        return length;
    }
}
