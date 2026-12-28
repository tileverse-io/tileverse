/*
 * Copyright (c) 2025 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static io.tileverse.storage.http.HttpStorageProvider.HTTP_AUTH_API_KEY;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_AUTH_API_KEY_HEADERNAME;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_AUTH_API_KEY_VALUE_PREFIX;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_AUTH_BEARER_TOKEN;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_AUTH_PASSWORD;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_AUTH_USERNAME;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_CONNECTION_TIMEOUT_MILLIS;
import static io.tileverse.storage.http.HttpStorageProvider.HTTP_TRUST_ALL_SSL_CERTIFICATES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.tileverse.storage.Storage;
import io.tileverse.storage.StorageConfig;
import io.tileverse.storage.StorageFactory;
import io.tileverse.storage.batch.BatchProviderHelper;
import io.tileverse.storage.batch.BatchSettings;
import io.tileverse.storage.spi.ProcessSettings;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Map;
import java.util.OptionalInt;
import java.util.Properties;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies that {@link HttpStorageProvider#createStorage(StorageConfig)} threads HTTP-specific configuration into the
 * {@link HttpStorage} so that subsequent {@link HttpStorage#openRangeReader(String) openRangeReader} / {@code read} /
 * {@code stat} calls inherit the configured authentication, SSL trust, and connection timeout. The underlying
 * {@code HttpClient} carries SSL trust and connection timeout; the {@code HttpStorage} carries the
 * {@link HttpAuthentication}.
 */
class HttpStorageProviderTest {

    private static final URI TEST_URI = URI.create("https://example.com/data.bin");

    private HttpStorageProvider provider;

    @BeforeEach
    void setUp() {
        provider = new HttpStorageProvider();
    }

    @Test
    void defaults_ProduceNoAuthAndDefaultClient() {
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(new Properties()));
        assertThat(storage)
                .as("Default authentication should be NONE")
                .extracting("authentication")
                .isEqualTo(HttpAuthentication.NONE);
        assertThat(storage.client()).isNotNull();
    }

    @Test
    void batchParametersReachTheReader() {
        Properties props = new Properties();
        props.setProperty(BatchProviderHelper.BATCH_MAX_GAP.key(), "100");
        props.setProperty(BatchProviderHelper.BATCH_MAX_FETCH.key(), "2048");
        props.setProperty(BatchProviderHelper.BATCH_MAX_IN_FLIGHT_FETCHES.key(), "2");
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(props));

        try (HttpRangeReader reader = (HttpRangeReader) storage.openRangeReader("data.bin")) {
            assertThat(reader.batchSettings())
                    .isEqualTo(new BatchSettings(100, 2048, OptionalInt.of(2), BatchSettings.HTTP_MIN_PIECE_BYTES));
        }
    }

    @Test
    void batchDefaultsReachTheReader() {
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(new Properties()));

        try (HttpRangeReader reader = (HttpRangeReader) storage.openRangeReader("data.bin")) {
            assertThat(reader.batchSettings()).isEqualTo(BatchSettings.httpDefaults());
            assertThat(reader.minPieceBytes()).isEqualTo(BatchSettings.HTTP_MIN_PIECE_BYTES);
        }
    }

    // the factory copies the declared default of a parameter into the config, as if the user had set it
    @Test
    void unsetInFlightReachesTheReader() throws IOException {
        try (Storage storage = StorageFactory.open(TEST_URI);
                HttpRangeReader reader = (HttpRangeReader) storage.openRangeReader("data.bin")) {
            BatchSettings settings = reader.batchSettings();

            assertThat(settings.maxInFlightFetches()).isEmpty();
            assertThat(settings.concurrencyCap()).isEqualTo(8);
        }
    }

    @Test
    void explicitEightStaysEight() throws IOException {
        URI uri = URI.create("https://eight-in-flight.example.com/data.bin");
        HttpOrigins.processWide().forget(uri);
        StorageConfig config = new StorageConfig(uri).setParameter(BatchProviderHelper.BATCH_MAX_IN_FLIGHT_FETCHES, 8);

        try (Storage storage = StorageFactory.open(config);
                HttpRangeReader reader = (HttpRangeReader) storage.openRangeReader("data.bin")) {
            assertThat(reader.batchSettings().maxInFlightFetches()).hasValue(8);

            reader.origin().multiRange().refused(uri, HttpClient.Version.HTTP_2);
            assertThat(reader.maxConcurrentFetches()).isEqualTo(8);
        } finally {
            HttpOrigins.processWide().forget(uri);
        }
    }

    @Test
    void anInvalidParameterFailsTheOpenWithoutKeepingAClient() {
        HttpClientCache clientCache = new HttpClientCache();
        HttpStorageProvider leasingProvider = new HttpStorageProvider(clientCache);
        Properties props = new Properties();
        props.setProperty(BatchProviderHelper.BATCH_MAX_FETCH.key(), "0");
        StorageConfig config = createConfig(props);

        assertThatThrownBy(() -> leasingProvider.createStorage(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("maxFetchBytes");

        assertThat(clientCache.entryCount()).isZero();
    }

    @Test
    void malformedLimitFailsTheOpen() {
        Map<String, String> systemProperties = Map.of(HttpClientSettings.MAX_CONCURRENCY, "many");
        ProcessSettings process = new ProcessSettings(systemProperties::get, variable -> null);
        HttpOrigins origins = new HttpOrigins(() -> HttpClientSettings.resolve(process));
        HttpClientCache clientCache = new HttpClientCache();
        HttpStorageProvider leasingProvider = new HttpStorageProvider(clientCache, origins);
        StorageConfig config = createConfig(new Properties());

        assertThatThrownBy(() -> leasingProvider.createStorage(config))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(HttpClientSettings.MAX_CONCURRENCY);

        assertThat(clientCache.entryCount()).isZero();
    }

    @Test
    void storagesShareTheirOrigin() {
        HttpOrigins origins = new HttpOrigins(HttpClientSettings::ofProcess);
        HttpStorageProvider limitedProvider = new HttpStorageProvider(new HttpClientCache(), origins);
        Properties otherClient = new Properties();
        otherClient.setProperty(HTTP_CONNECTION_TIMEOUT_MILLIS.key(), "10000");

        Storage one = limitedProvider.createStorage(createConfig(new Properties()));
        Storage other = limitedProvider.createStorage(createConfig(otherClient));

        HttpOrigin origin = origins.of(TEST_URI);
        assertThat(originOfAReaderOf(one)).isSameAs(origin);
        assertThat(originOfAReaderOf(other)).isSameAs(origin);
    }

    @Test
    void borrowedClientsShareTheOrigin() {
        Storage storage = HttpStorageProvider.open(TEST_URI, HttpClient.newHttpClient());

        HttpOrigin origin = HttpOrigins.processWide().of(TEST_URI);
        assertThat(originOfAReaderOf(storage)).isSameAs(origin);
    }

    private static HttpOrigin originOfAReaderOf(Storage storage) {
        try (HttpRangeReader reader = (HttpRangeReader) storage.openRangeReader("data.bin")) {
            return reader.origin();
        }
    }

    @Test
    void providerDeclaresTheBatchParameters() {
        assertThat(provider.getParameters()).containsAll(BatchProviderHelper.configParameters());
    }

    @Test
    void connectionTimeout_PropagatesToHttpClient() {
        Properties props = new Properties();
        props.setProperty(HTTP_CONNECTION_TIMEOUT_MILLIS.key(), "10000");
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(props));
        HttpClient client = storage.client();
        assertThat(client.connectTimeout()).contains(Duration.ofMillis(10000));
    }

    @Test
    void trustAllCertificates_OverridesDefaultSslContext() {
        Properties trustAll = new Properties();
        trustAll.setProperty(HTTP_TRUST_ALL_SSL_CERTIFICATES.key(), "true");
        HttpStorage trusted = (HttpStorage) provider.createStorage(createConfig(trustAll));
        HttpStorage defaulted = (HttpStorage) provider.createStorage(createConfig(new Properties()));
        HttpClient trustedClient = trusted.client();
        HttpClient defaultedClient = defaulted.client();
        assertThat(trustedClient.sslContext())
                .as("trust-all should produce a custom SSLContext distinct from the JVM default")
                .isNotSameAs(defaultedClient.sslContext());
    }

    @Test
    void basicAuthentication_RequiresBothUserAndPassword() {
        Properties both = new Properties();
        both.setProperty(HTTP_AUTH_USERNAME.key(), "testuser");
        both.setProperty(HTTP_AUTH_PASSWORD.key(), "testpass");
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(both));
        assertThat(storage)
                .extracting("authentication")
                .isInstanceOf(BasicAuthentication.class)
                .hasFieldOrPropertyWithValue("username", "testuser")
                .hasFieldOrPropertyWithValue("password", "testpass");

        Properties userOnly = new Properties();
        userOnly.setProperty(HTTP_AUTH_USERNAME.key(), "testuser");
        HttpStorage withoutPwd = (HttpStorage) provider.createStorage(createConfig(userOnly));
        assertThat(withoutPwd).extracting("authentication").isEqualTo(HttpAuthentication.NONE);
    }

    @Test
    void bearerTokenAuthentication() {
        Properties props = new Properties();
        props.setProperty(HTTP_AUTH_BEARER_TOKEN.key(), "eyJhbGciOiJIUzI1NiJ9");
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(props));
        assertThat(storage)
                .extracting("authentication")
                .isInstanceOf(BearerTokenAuthentication.class)
                .hasFieldOrPropertyWithValue("token", "eyJhbGciOiJIUzI1NiJ9");
    }

    @Test
    void apiKeyAuthentication_WithAndWithoutPrefix() {
        Properties noPrefix = new Properties();
        noPrefix.setProperty(HTTP_AUTH_API_KEY_HEADERNAME.key(), "X-API-Key");
        noPrefix.setProperty(HTTP_AUTH_API_KEY.key(), "abc123");
        HttpStorage s1 = (HttpStorage) provider.createStorage(createConfig(noPrefix));
        assertThat(s1)
                .extracting("authentication")
                .isInstanceOf(ApiKeyAuthentication.class)
                .hasFieldOrPropertyWithValue("headerName", "X-API-Key")
                .hasFieldOrPropertyWithValue("apiKey", "abc123");

        Properties withPrefix = new Properties();
        withPrefix.setProperty(HTTP_AUTH_API_KEY_HEADERNAME.key(), "Authorization");
        withPrefix.setProperty(HTTP_AUTH_API_KEY.key(), "xyz789");
        withPrefix.setProperty(HTTP_AUTH_API_KEY_VALUE_PREFIX.key(), "ApiKey ");
        HttpStorage s2 = (HttpStorage) provider.createStorage(createConfig(withPrefix));
        assertThat(s2)
                .extracting("authentication")
                .isInstanceOf(ApiKeyAuthentication.class)
                .hasFieldOrPropertyWithValue("headerName", "Authorization")
                .hasFieldOrPropertyWithValue("apiKey", "xyz789")
                .hasFieldOrPropertyWithValue("valuePrefix", "ApiKey ");
    }

    @Test
    void apiKeyAuthentication_RequiresBothHeaderAndKey() {
        Properties props = new Properties();
        props.setProperty(HTTP_AUTH_API_KEY_HEADERNAME.key(), "X-API-Key");
        // no key
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(props));
        assertThat(storage).extracting("authentication").isEqualTo(HttpAuthentication.NONE);
    }

    @Test
    void authenticationPrecedence_BasicWinsOverBearerOverApiKey() {
        Properties allThree = new Properties();
        allThree.setProperty(HTTP_AUTH_USERNAME.key(), "user");
        allThree.setProperty(HTTP_AUTH_PASSWORD.key(), "pass");
        allThree.setProperty(HTTP_AUTH_BEARER_TOKEN.key(), "token");
        allThree.setProperty(HTTP_AUTH_API_KEY_HEADERNAME.key(), "X-API-Key");
        allThree.setProperty(HTTP_AUTH_API_KEY.key(), "key");
        HttpStorage storage = (HttpStorage) provider.createStorage(createConfig(allThree));
        assertThat(storage)
                .as("Basic auth has highest precedence when fully specified")
                .extracting("authentication")
                .isInstanceOf(BasicAuthentication.class);
    }

    @Test
    void getParameters_ExposesHttpAuthAndTuningParameters() {
        assertThat(provider.getParameters())
                .contains(
                        HTTP_CONNECTION_TIMEOUT_MILLIS,
                        HTTP_TRUST_ALL_SSL_CERTIFICATES,
                        HTTP_AUTH_USERNAME,
                        HTTP_AUTH_PASSWORD,
                        HTTP_AUTH_BEARER_TOKEN,
                        HTTP_AUTH_API_KEY_HEADERNAME,
                        HTTP_AUTH_API_KEY,
                        HTTP_AUTH_API_KEY_VALUE_PREFIX);
    }

    private StorageConfig createConfig(Properties props) {
        props.put(StorageConfig.URI_KEY, TEST_URI);
        return StorageConfig.fromProperties(props);
    }
}
