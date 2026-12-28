/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.tileverse.storage.http.RequestLimit.Permit;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

class PermittedResponseTest {

    private static final Duration STALL = Duration.ofMillis(500);

    private final RequestLimit limit = new RequestLimit("http://tiles.test:80", new HttpClientSettings(1, STALL));

    static Stream<Arguments> waysToReadAByte() {
        BodyRead singleByte = InputStream::read;
        BodyRead intoAnArray = body -> body.read(new byte[1]);
        return Stream.of(
                Arguments.argumentSet("a single byte", singleByte),
                Arguments.argumentSet("into an array", intoAnArray));
    }

    @ParameterizedTest
    @MethodSource("waysToReadAByte")
    void endOfBodyGivesThePermitBack(BodyRead way) throws Exception {
        InputStream body = permitted(new ByteArrayInputStream(new byte[1])).body();

        assertThat(way.read(body)).isNotEqualTo(-1);
        assertThat(limit.available()).as("before the end is read").isZero();

        assertThat(way.read(body)).isEqualTo(-1);
        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    void closeGivesThePermitBack() throws Exception {
        InputStream body = permitted(new ByteArrayInputStream(new byte[10])).body();

        body.close();

        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    void failedCloseGivesThePermitBack() throws Exception {
        InputStream body = permitted(new BrokenInputStream()).body();

        assertThatThrownBy(body::close).isInstanceOf(IOException.class);

        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    void readingThenClosingGivesOnePermit() throws Exception {
        try (InputStream body =
                permitted(new ByteArrayInputStream(new byte[10])).body()) {
            body.readAllBytes();
        }

        assertThat(limit.available()).isEqualTo(1);
    }

    @Test
    void bodyIsOneStream() throws Exception {
        HttpResponse<InputStream> response = permitted(new ByteArrayInputStream(new byte[10]));

        assertThat(response.body()).isSameAs(response.body());
    }

    // the body takes three times the stall timeout, one byte at a time
    @ParameterizedTest
    @MethodSource("waysToReadAByte")
    @SuppressWarnings("java:S2925") // the bytes arrive at the pace of a server
    void slowBodyKeepsTheWaitAlive(BodyRead way) throws Exception {
        InputStream body = permitted(new ByteArrayInputStream(new byte[75])).body();
        FutureTask<Permit> waiter = new FutureTask<>(limit::acquire);
        new Thread(waiter, "permitted-response-test-waiter").start();
        await().until(() -> limit.waiting() == 1);

        while (way.read(body) != -1) {
            Thread.sleep(20);
        }

        waiter.get(10, TimeUnit.SECONDS).release();
        assertThat(limit.available()).isEqualTo(1);
    }

    /** An answer holding the only permit of the limit. */
    @SuppressWarnings("unchecked")
    private HttpResponse<InputStream> permitted(InputStream body) throws InterruptedException {
        HttpResponse<InputStream> answer = mock(HttpResponse.class);
        when(answer.body()).thenReturn(body);
        return new PermittedResponse(answer, limit, limit.acquire());
    }

    /** Reads one byte of a body, or -1 at its end. */
    @FunctionalInterface
    private interface BodyRead {
        int read(InputStream body) throws IOException;
    }

    private static final class BrokenInputStream extends InputStream {

        @Override
        public int read() throws IOException {
            throw new IOException("broken");
        }

        @Override
        public void close() throws IOException {
            throw new IOException("broken");
        }
    }
}
