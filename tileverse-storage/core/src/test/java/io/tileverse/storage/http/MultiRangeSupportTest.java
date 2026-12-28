/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.storage.http.MultiRangeSupport.Refusal;
import java.net.URI;
import java.net.http.HttpClient.Version;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;

class MultiRangeSupportTest {

    private static final URI FILE_A = URI.create("https://example.com/a");
    private static final URI FILE_B = URI.create("https://example.com/b");

    private final AtomicLong clock = new AtomicLong();
    private final MultiRangeSupport support = new MultiRangeSupport(clock::get);

    @Test
    void firstRefusalCountsForTheServer() {
        support.refused(FILE_A, Version.HTTP_1_1);

        assertThat(support.refusalFor(FILE_A)).isPresent();
        assertThat(support.refusalFor(FILE_B)).isPresent();
    }

    @Test
    void laterRefusalCountsForTheFile() {
        support.answered();

        support.refused(FILE_A, Version.HTTP_1_1);

        assertThat(support.refusalFor(FILE_A)).isPresent();
        assertThat(support.refusalFor(FILE_B)).isEmpty();
    }

    @Test
    void refusalsAreForgottenAfterAnHour() {
        MultiRangeSupport mixedServer = new MultiRangeSupport(clock::get);
        mixedServer.answered();
        support.refused(FILE_A, Version.HTTP_1_1);
        mixedServer.refused(FILE_A, Version.HTTP_1_1);

        clock.set(Duration.ofMinutes(59).toNanos());
        assertThat(support.refusalFor(FILE_A)).isPresent();
        assertThat(mixedServer.refusalFor(FILE_A)).isPresent();

        clock.set(Duration.ofMinutes(61).toNanos());
        assertThat(support.refusalFor(FILE_A)).isEmpty();
        assertThat(mixedServer.refusalFor(FILE_A)).isEmpty();
    }

    @Test
    void refusalKeepsItsHttpVersion() {
        MultiRangeSupport mixedServer = new MultiRangeSupport(clock::get);
        mixedServer.answered();

        support.refused(FILE_A, Version.HTTP_2);
        mixedServer.refused(FILE_A, Version.HTTP_2);

        assertThat(support.refusalFor(FILE_A)).map(Refusal::version).hasValue(Version.HTTP_2);
        assertThat(mixedServer.refusalFor(FILE_A)).map(Refusal::version).hasValue(Version.HTTP_2);
    }
}
