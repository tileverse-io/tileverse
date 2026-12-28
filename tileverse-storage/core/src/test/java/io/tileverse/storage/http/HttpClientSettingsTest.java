/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.storage.spi.ProcessSettings;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HttpClientSettingsTest {

    private static final String MAX_CONCURRENCY = "io.tileverse.storage.http-client.max-concurrency";
    private static final String MAX_CONCURRENCY_VARIABLE = "IO_TILEVERSE_STORAGE_HTTPCLIENT_MAXCONCURRENCY";
    private static final String STALLED_SERVER_TIMEOUT = "io.tileverse.storage.http-client.stalled-server-timeout";
    private static final String STALLED_SERVER_TIMEOUT_VARIABLE =
            "IO_TILEVERSE_STORAGE_HTTPCLIENT_STALLEDSERVERTIMEOUT";

    private final Map<String, String> systemProperties = new HashMap<>();
    private final Map<String, String> environment = new HashMap<>();
    private final ProcessSettings process = new ProcessSettings(systemProperties::get, environment::get);

    @Test
    void unsetSettingsTakeTheDefaults() {
        HttpClientSettings settings = HttpClientSettings.resolve(process);

        assertThat(settings).isEqualTo(new HttpClientSettings(50, Duration.ofSeconds(30)));
    }

    @Test
    void variablesSetTheValues() {
        environment.put(MAX_CONCURRENCY_VARIABLE, "20");
        environment.put(STALLED_SERVER_TIMEOUT_VARIABLE, "PT1M");

        HttpClientSettings settings = HttpClientSettings.resolve(process);

        assertThat(settings).isEqualTo(new HttpClientSettings(20, Duration.ofMinutes(1)));
    }

    @Test
    void propertiesWinOverVariables() {
        systemProperties.put(MAX_CONCURRENCY, "10");
        environment.put(MAX_CONCURRENCY_VARIABLE, "20");
        systemProperties.put(STALLED_SERVER_TIMEOUT, "5s");
        environment.put(STALLED_SERVER_TIMEOUT_VARIABLE, "PT1M");

        HttpClientSettings settings = HttpClientSettings.resolve(process);

        assertThat(settings).isEqualTo(new HttpClientSettings(10, Duration.ofSeconds(5)));
    }

    @ParameterizedTest
    @ValueSource(strings = {MAX_CONCURRENCY, STALLED_SERVER_TIMEOUT})
    void zeroIsRejected(String property) {
        systemProperties.put(property, "0");

        assertThatThrownBy(() -> HttpClientSettings.resolve(process))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(property);
    }

    @Test
    void valuesMustBePositive() {
        Duration timeout = Duration.ofSeconds(30);

        assertThatThrownBy(() -> new HttpClientSettings(0, timeout))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxConcurrency");
        assertThatThrownBy(() -> new HttpClientSettings(50, Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("stalledServerTimeout");
    }
}
