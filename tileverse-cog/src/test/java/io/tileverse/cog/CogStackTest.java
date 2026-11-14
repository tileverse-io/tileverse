/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.cog.CogImage.CogStack;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.NotFoundException;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.cache.CachingRangeReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.OptionalLong;
import java.util.Properties;
import org.junit.jupiter.api.Test;

@SuppressWarnings("java:S5778") // the lambdas build the arguments of the call under test inline
class CogStackTest {

    @Test
    void opensReadsAndClosesTwice() throws IOException {
        Path fixture = Fixtures.path(Fixtures.COG_DEFLATE);
        byte[] fileBytes = Files.readAllBytes(fixture);

        CogStack stack = CogStack.open(uriOf(fixture), new Properties());

        ByteBuffer firstByte = stack.reader().readRange(0, 1);
        firstByte.flip();
        assertThat(firstByte.get()).isEqualTo(fileBytes[0]);

        stack.close();
        stack.close();
    }

    // the byte-range cache is the storage's, as its parameters set it; the stack adds none of its own
    @Test
    void addsNoCacheOfItsOwn() throws IOException {
        Path fixture = Fixtures.path(Fixtures.COG_DEFLATE);
        ByteArrayRangeReader reader = new ByteArrayRangeReader(Files.readAllBytes(fixture));

        try (CogStack over = CogStack.over(reader);
                CogStack opened = CogStack.open(uriOf(fixture), new Properties())) {
            assertThat(over.reader()).isSameAs(reader);
            assertThat(opened.reader()).isNotInstanceOf(CachingRangeReader.class);
        }
    }

    @Test
    void closingTheStackClosesTheReaderGiven() throws IOException {
        ClosableReader reader = new ClosableReader(new ByteArrayRangeReader(new byte[16]));

        CogStack.over(reader).close();

        assertThat(reader.closed()).isTrue();
    }

    @Test
    void missingObjectIsNotFound() {
        Path existingDirectory = Fixtures.path(Fixtures.COG_DEFLATE).getParent();
        String missingObjectUri = uriOf(existingDirectory.resolve("does-not-exist.tif"));

        // The file backend throws NotFoundException before the reader exists, exactly where the opened Storage would
        // leak. No suppressed exception means closing it on the way out did not throw.
        assertThatThrownBy(() -> CogStack.open(missingObjectUri, new Properties()))
                .isInstanceOf(NotFoundException.class)
                .satisfies(failure -> assertThat(failure.getSuppressed()).isEmpty());
    }

    @Test
    void failedOpenLeavesDirectoryUsable() throws IOException {
        Path existingFixture = Fixtures.path(Fixtures.COG_DEFLATE);
        byte[] fixtureBytes = Files.readAllBytes(existingFixture);
        String missingObjectUri = uriOf(existingFixture.resolveSibling("does-not-exist.tif"));

        assertThatThrownBy(() -> CogStack.open(missingObjectUri, new Properties()))
                .isInstanceOf(NotFoundException.class);

        try (CogStack stack = CogStack.open(uriOf(existingFixture), new Properties())) {
            ByteBuffer firstByte = stack.reader().readRange(0, 1);
            firstByte.flip();
            assertThat(firstByte.get()).isEqualTo(fixtureBytes[0]);
        }
    }

    @Test
    void rejectsAUriThatCannotBeResolved() {
        String garbage = "not-a-uri-and-not-a-path";

        assertThatThrownBy(() -> CogStack.open(garbage, new Properties()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(garbage);
    }

    private static String uriOf(Path file) {
        return file.toUri().toString();
    }

    /** A reader recording whether it was closed. */
    private static final class ClosableReader implements RangeReader {

        private final RangeReader delegate;

        private boolean closed;

        ClosableReader(RangeReader delegate) {
            this.delegate = delegate;
        }

        boolean closed() {
            return closed;
        }

        @Override
        public int readRange(long offset, int length, ByteBuffer target) {
            return delegate.readRange(offset, length, target);
        }

        @Override
        public BatchReadResult readRanges(List<RangeRequest> requests) {
            return delegate.readRanges(requests);
        }

        @Override
        public OptionalLong size() {
            return delegate.size();
        }

        @Override
        public String getSourceIdentifier() {
            return delegate.getSourceIdentifier();
        }

        @Override
        public void close() throws IOException {
            closed = true;
            delegate.close();
        }
    }
}
