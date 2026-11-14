/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog;

import static org.assertj.core.api.Assertions.assertThat;

import io.tileverse.cog.CogImageSummary.GeoKeys;
import org.junit.jupiter.api.Test;

class GeoKeysTest {

    private static final int PROJECTED = 3072;
    private static final int GEOGRAPHIC = 2048;

    @Test
    void readsAProjectedCode() {
        GeoKeys keys = GeoKeys.parse(directory(PROJECTED, 0, 32633));

        assertThat(keys.present()).isTrue();
        assertThat(keys.epsgCode()).hasValue(32633);
    }

    @Test
    void readsAGeographicCode() {
        assertThat(GeoKeys.parse(directory(GEOGRAPHIC, 0, 4326)).epsgCode()).hasValue(4326);
    }

    @Test
    void projectedWinsOverItsBase() {
        int[] both = {1, 1, 0, 2, GEOGRAPHIC, 0, 1, 4326, PROJECTED, 0, 1, 32633};

        assertThat(GeoKeys.parse(both).epsgCode()).hasValue(32633);
    }

    @Test
    void userDefinedHasNoCode() {
        GeoKeys keys = GeoKeys.parse(directory(PROJECTED, 0, 32767));

        assertThat(keys.present()).isTrue();
        assertThat(keys.epsgCode()).isEmpty();
    }

    // GDAL writes the geographic key of a custom projection too, naming its base CRS
    @Test
    void aCustomProjectionHasNoCode() {
        int[] custom = {1, 1, 0, 2, GEOGRAPHIC, 0, 1, 4269, PROJECTED, 0, 1, 32767};

        assertThat(GeoKeys.parse(custom).epsgCode()).isEmpty();
    }

    @Test
    void anUndefinedProjectionIsSkipped() {
        int[] undefined = {1, 1, 0, 2, GEOGRAPHIC, 0, 1, 4326, PROJECTED, 0, 1, 0};

        assertThat(GeoKeys.parse(undefined).epsgCode()).hasValue(4326);
    }

    // GeoTIFF reserves the codes below 1024
    @Test
    void aReservedCodeIsNoEpsgCode() {
        int[] reservedOverItsBase = {1, 1, 0, 2, GEOGRAPHIC, 0, 1, 4326, PROJECTED, 0, 1, 5};

        assertThat(GeoKeys.parse(directory(PROJECTED, 0, 1023)).epsgCode()).isEmpty();
        assertThat(GeoKeys.parse(directory(PROJECTED, 0, 1024)).epsgCode()).hasValue(1024);
        assertThat(GeoKeys.parse(reservedOverItsBase).epsgCode()).isEmpty();
    }

    // a value stored in another tag, such as GeoAsciiParams, names no EPSG code
    @Test
    void anOutOfLineValueHasNoCode() {
        assertThat(GeoKeys.parse(directory(PROJECTED, 34737, 5)).epsgCode()).isEmpty();
    }

    @Test
    void aTruncatedDirectoryHasNoCode() {
        assertThat(GeoKeys.parse(new int[] {1, 1, 0, 3, PROJECTED, 0}).epsgCode())
                .isEmpty();
    }

    @Test
    void noneHasNoKeys() {
        assertThat(GeoKeys.NONE.present()).isFalse();
    }

    /** A directory of one key: its header, then the key, its tag location, its count and its value. */
    private static int[] directory(int key, int location, int value) {
        return new int[] {1, 1, 0, 1, key, location, 1, value};
    }
}
