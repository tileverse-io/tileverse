/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.storage.StorageConfig;
import io.tileverse.storage.StorageParameter;
import java.net.URI;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Resolution of the {@code storage.batch.*} parameters: the parameter on the config, else the computed default. */
class BatchProviderHelperTest {

    private static final URI BASE = URI.create("s3://bucket/prefix/");

    @Test
    void explicitParametersWinOverTheComputedDefaults() {
        StorageConfig config = new StorageConfig(BASE)
                .setParameter(BatchProviderHelper.BATCH_MAX_GAP, 100)
                .setParameter(BatchProviderHelper.BATCH_MAX_FETCH, 2048)
                .setParameter(BatchProviderHelper.BATCH_MAX_IN_FLIGHT_FETCHES, 2);

        assertThat(BatchProviderHelper.objectStoreSettings(config)).isEqualTo(new BatchSettings(100, 2048, 2));
    }

    @Test
    void withoutParametersTheComputedDefaultsApply() {
        StorageConfig config = new StorageConfig(BASE);

        BatchSettings objectStore = BatchProviderHelper.objectStoreSettings(config);
        BatchSettings http = BatchProviderHelper.httpSettings(config);

        assertThat(objectStore.maxGapBytes()).isBetween(340_000, 360_000);
        assertThat(http.maxGapBytes()).isBetween(225_000, 240_000);
        assertThat(objectStore.maxFetchBytes()).isEqualTo(CoalescingPolicy.DEFAULT_MAX_FETCH_BYTES);
        assertThat(objectStore.maxInFlightFetches()).isEmpty();
        assertThat(http.maxInFlightFetches()).isEmpty();
    }

    @Test
    void shortestPieceFollowsTheBackend() {
        StorageConfig unset = new StorageConfig(BASE);
        StorageConfig set = new StorageConfig(BASE)
                .setParameter(BatchProviderHelper.BATCH_MAX_GAP, 100)
                .setParameter(BatchProviderHelper.BATCH_MAX_FETCH, 2048)
                .setParameter(BatchProviderHelper.BATCH_MAX_IN_FLIGHT_FETCHES, 2);

        assertThat(List.of(unset, set)).allSatisfy(config -> {
            assertThat(BatchProviderHelper.objectStoreSettings(config).minPieceBytes())
                    .isEqualTo(BatchSettings.OBJECT_STORE_MIN_PIECE_BYTES);
            assertThat(BatchProviderHelper.httpSettings(config).minPieceBytes())
                    .isEqualTo(BatchSettings.HTTP_MIN_PIECE_BYTES);
        });
    }

    @Test
    void stringValuesFromPropertiesConvert() {
        StorageConfig config = new StorageConfig(BASE)
                .setParameter(BatchProviderHelper.BATCH_MAX_GAP.key(), "-1")
                .setParameter(BatchProviderHelper.BATCH_MAX_IN_FLIGHT_FETCHES.key(), "0");

        BatchSettings settings = BatchProviderHelper.httpSettings(config);

        assertThat(settings.maxGapBytes()).isEqualTo(-1);
        assertThat(settings.maxInFlightFetches()).hasValue(0);
    }

    @Test
    void batchParametersFollowTheProviderOwnParameters() {
        StorageParameter<String> own = StorageParameter.builder()
                .key("storage.test.own")
                .title("own")
                .description("own")
                .type(String.class)
                .group("test")
                .build();

        List<StorageParameter<?>> params = BatchProviderHelper.withBatchParameters(List.of(own));

        assertThat(params)
                .containsExactly(
                        own,
                        BatchProviderHelper.BATCH_MAX_GAP,
                        BatchProviderHelper.BATCH_MAX_FETCH,
                        BatchProviderHelper.BATCH_MAX_IN_FLIGHT_FETCHES)
                .filteredOn(param -> param != own)
                .allSatisfy(param -> assertThat(param.group()).isEqualTo(StorageParameter.GROUP_BATCH));
    }
}
