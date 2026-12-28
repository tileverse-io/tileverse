/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.storage.TransientStorageException;
import java.net.URI;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class HttpOriginsTest {

    private final HttpClientSettings settings = new HttpClientSettings(2, Duration.ofSeconds(30));
    private final HttpOrigins origins = new HttpOrigins(() -> settings);

    @ParameterizedTest
    @CsvSource({
        "https://Example.com/a, https://example.com:443/b",
        "HTTP://example.com/a, http://EXAMPLE.com:80/b?c=d",
        "http://[::1]/a, http://[::1]:80/b"
    })
    void defaultPortAndCaseShareAnOrigin(URI one, URI other) {
        HttpOrigin origin = origins.of(one);

        assertThat(origins.of(other)).isSameAs(origin);
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://example.com/a", "https://www.example.com/a", "https://example.com:8443/a"})
    void schemeHostAndPortSeparate(URI other) {
        HttpOrigin origin = origins.of(URI.create("https://example.com/a"));

        assertThat(origins.of(other)).isNotSameAs(origin);
    }

    // java.net.URI finds no host in a name with an underscore
    @Test
    void authorityStandsForAMissingHost() {
        HttpOrigin origin = origins.of(URI.create("http://tile_server:8080/a"));

        assertThat(origins.of(URI.create("http://Tile_Server:8080/b"))).isSameAs(origin);
        assertThat(origins.of(URI.create("http://other_server:8080/a"))).isNotSameAs(origin);
    }

    // java.net.URI finds no host in this name, and its authority includes the user info
    @Test
    void userInfoSharesAnOrigin() {
        HttpOrigin origin = origins.of(URI.create("http://user:secret@some_host:8080/a"));

        assertThat(origins.of(URI.create("http://some_host:8080/b"))).isSameAs(origin);
    }

    @Test
    void failureNamesNoUserInfo() throws InterruptedException {
        HttpClientSettings stalledAtOnce = new HttpClientSettings(1, Duration.ofMillis(1));
        HttpOrigins stalledServers = new HttpOrigins(() -> stalledAtOnce);
        URI withUserInfo = URI.create("http://user:secret@some_host:8080/a");
        RequestLimit limit = stalledServers.of(withUserInfo).limit();
        limit.acquire();

        assertThatThrownBy(limit::acquire)
                .isInstanceOf(TransientStorageException.class)
                .hasMessageContaining("http://some_host:8080 ")
                .hasMessageNotContaining("secret");
    }

    @ParameterizedTest
    @ValueSource(strings = {"relative/path", "urn:isbn:0451450523", "file:/data/tiles"})
    void anyUriHasAnOrigin(URI uri) {
        assertThat(origins.of(uri)).isNotNull();
    }

    @Test
    void forgottenOriginStartsClean() throws InterruptedException {
        URI uri = URI.create("https://example.com/a");
        HttpOrigin origin = origins.of(uri);
        origin.limit().acquire();

        origins.forget(URI.create("https://EXAMPLE.com:443/b"));

        HttpOrigin next = origins.of(uri);
        assertThat(next).isNotSameAs(origin);
        assertThat(next.limit().available()).isEqualTo(2);
    }

    @Test
    void processHasOneSetOfOrigins() {
        URI uri = URI.create("https://one-set-of-origins.test/a");

        HttpOrigin origin = HttpOrigins.processWide().of(uri);

        assertThat(HttpOrigins.processWide().of(uri)).isSameAs(origin);
    }
}
