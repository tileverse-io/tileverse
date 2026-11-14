/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.cog.collection;

import io.tileverse.cog.Fixtures;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;

/** Copies the GDAL fixtures into a test folder under chosen keys, standing in for the objects of a bucket. */
public final class FixtureFolder {

    private FixtureFolder() {}

    /**
     * Copies {@code fixture} to {@code key} under {@code root}, creating the folders of the key.
     *
     * @param root the folder standing in for the container
     * @param key the key of the copy, relative to {@code root}, with {@code /} separators
     * @param fixture one of the {@link Fixtures} name constants
     * @return the copied file
     * @throws IOException if the copy fails
     */
    public static Path put(Path root, String key, String fixture) throws IOException {
        Path target = root.resolve(key);
        Files.createDirectories(target.getParent());
        return Files.copy(Fixtures.path(fixture), target, StandardCopyOption.REPLACE_EXISTING);
    }
}
