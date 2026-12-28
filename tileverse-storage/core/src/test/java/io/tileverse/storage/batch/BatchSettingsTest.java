/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.OptionalInt;
import org.junit.jupiter.api.Test;

class BatchSettingsTest {

    @Test
    void rejectsANonPositiveFetchCap() {
        assertThatThrownBy(() -> new BatchSettings(0, 0, 8)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new BatchSettings(0, -1, 8)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsANegativeInFlightBound() {
        assertThatThrownBy(() -> new BatchSettings(0, 1024, -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsANullInFlightBound() {
        assertThatThrownBy(() -> new BatchSettings(0, 1024, null, 1024))
                .isInstanceOf(NullPointerException.class)
                .hasMessage("maxInFlightFetches cannot be null");
    }

    @Test
    void rejectsANonPositivePieceLength() {
        OptionalInt unset = OptionalInt.empty();
        assertThatThrownBy(() -> new BatchSettings(0, 1024, unset, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("minPieceBytes must be positive: 0");
        assertThatThrownBy(() -> new BatchSettings(0, 1024, unset, -1)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void negativeGapMeansNoMerging() {
        BatchSettings settings = new BatchSettings(-1, 1024, 8);
        assertThat(settings.coalescingPolicy().maxGapBytes()).isNegative();
    }

    @Test
    void zeroInFlightRemovesTheBound() {
        assertThat(new BatchSettings(0, 1024, 0).concurrencyCap()).isEqualTo(Integer.MAX_VALUE);
        assertThat(new BatchSettings(0, 1024, 3).concurrencyCap()).isEqualTo(3);
    }

    @Test
    void coalescingPolicyReflectsTheGapAndTheFetchCap() {
        assertThat(new BatchSettings(100, 2048, 8).coalescingPolicy()).isEqualTo(new CoalescingPolicy(100, 2048));
    }

    @Test
    void unsetInFlightCapsAtEight() {
        BatchSettings set = new BatchSettings(0, 1024, 8);
        BatchSettings unset = new BatchSettings(0, 1024, OptionalInt.empty(), set.minPieceBytes());

        assertThat(unset.concurrencyCap()).isEqualTo(8);
        assertThat(unset).isNotEqualTo(set);
    }

    @Test
    void defaultsLeaveInFlightUnset() {
        BatchSettings objectStore = BatchSettings.objectStoreDefaults();
        BatchSettings http = BatchSettings.httpDefaults();

        assertThat(objectStore.coalescingPolicy()).isEqualTo(CoalescingPolicy.objectStoreDefaults());
        assertThat(objectStore.maxInFlightFetches()).isEmpty();
        assertThat(http.coalescingPolicy()).isEqualTo(CoalescingPolicy.httpDefaults());
        assertThat(http.maxInFlightFetches()).isEmpty();
    }

    @Test
    void shortestPieceDependsOnTheBackend() {
        int mib = 1024 * 1024;
        assertThat(BatchSettings.objectStoreDefaults().minPieceBytes()).isEqualTo(8 * mib);
        assertThat(BatchSettings.httpDefaults().minPieceBytes()).isEqualTo(16 * mib);
        assertThat(new BatchSettings(0, 1024, 8).minPieceBytes()).isEqualTo(8 * mib);
    }
}
