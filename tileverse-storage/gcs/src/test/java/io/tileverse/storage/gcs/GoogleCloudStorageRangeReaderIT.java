/*
 * Copyright (c) 2025 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.gcs;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.auth.Credentials;
import com.google.cloud.storage.BlobId;
import com.google.cloud.storage.BlobInfo;
import com.google.cloud.storage.BucketInfo;
import com.google.cloud.storage.Storage;
import com.google.cloud.storage.StorageOptions;
import io.aiven.testcontainers.fakegcsserver.FakeGcsServerContainer;
import io.tileverse.io.ByteRange;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.batch.BatchSettings;
import io.tileverse.storage.it.AbstractRangeReaderIT;
import io.tileverse.storage.it.TestUtil;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

/**
 * Integration tests for GoogleCloudStorageRangeReader using Google Cloud Storage emulator.
 *
 * <p>These tests verify that the {@link GoogleCloudStorageRangeReader} can correctly read ranges of bytes from a GCS
 * bucket using the Google Cloud Storage API against a local emulator container.
 */
@Testcontainers(disabledWithoutDocker = true)
class GoogleCloudStorageRangeReaderIT extends AbstractRangeReaderIT {

    private static final String BUCKET_NAME = "test-bucket";
    private static final String OBJECT_NAME = "test.bin";
    private static final String PROJECT_ID = "test-project";
    private static final Credentials NO_CREDENTIALS = new Credentials() {
        @Override
        public String getAuthenticationType() {
            return "None";
        }

        @Override
        public Map<String, List<String>> getRequestMetadata(java.net.URI uri) {
            return Collections.emptyMap();
        }

        @Override
        public boolean hasRequestMetadata() {
            return false;
        }

        @Override
        public boolean hasRequestMetadataOnly() {
            return false;
        }

        @Override
        public void refresh() {
            // no-op for emulator access
        }
    };

    private static Path testFile;
    private static Storage storage;

    static FakeGcsServerContainer gcsEmulator = new FakeGcsServerContainer();

    @BeforeAll
    static void setupGCS() throws IOException {
        // Create a test file
        testFile = TestUtil.createTempTestFile(TEST_FILE_SIZE);

        // Wait for the emulator to be ready
        gcsEmulator.start();

        // Configure the Storage client to use the emulator
        String emulatorEndpoint = gcsEmulator.url();

        // Create Storage client
        storage = StorageOptions.newBuilder()
                .setProjectId(PROJECT_ID)
                .setHost(emulatorEndpoint)
                .setCredentials(NO_CREDENTIALS)
                .build()
                .getService();

        // Create a bucket
        BucketInfo bucketInfo = BucketInfo.newBuilder(BUCKET_NAME).build();
        storage.create(bucketInfo);

        // Upload the test file
        byte[] fileContent = Files.readAllBytes(testFile);
        BlobId blobId = BlobId.of(BUCKET_NAME, OBJECT_NAME);
        BlobInfo blobInfo = BlobInfo.newBuilder(blobId).build();
        storage.create(blobInfo, fileContent);
    }

    @Override
    protected RangeReader createBaseReader() throws IOException {
        // Use explicit no-op credentials so local ADC state does not interfere with emulator tests.
        String emulatorEndpoint = gcsEmulator.url();

        Storage gcsClient = StorageOptions.newBuilder()
                .setProjectId(PROJECT_ID)
                .setHost(emulatorEndpoint)
                .setCredentials(NO_CREDENTIALS)
                .build()
                .getService();

        java.net.URI bucketUri = java.net.URI.create("gs://" + BUCKET_NAME + "/");
        io.tileverse.storage.Storage tileverseStorage = GoogleCloudStorageProvider.open(bucketUri, gcsClient);
        try {
            return io.tileverse.storage.RangeReaderTestSupport.bundle(
                    tileverseStorage.openRangeReader(OBJECT_NAME), tileverseStorage);
        } catch (RuntimeException e) {
            try {
                tileverseStorage.close();
            } catch (IOException suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
    }

    // the end of the object falls inside the third of four pieces
    @Test
    void splitRequestLandsWhole() {
        BatchSettings fourPieces = new BatchSettings(0, 16 * 1024, OptionalInt.of(4), 8 * 1024);
        ByteRange range = ByteRange.of(TEST_FILE_SIZE - 30 * 1024L, 50 * 1024);
        ByteBuffer target = ByteBuffer.allocateDirect(60 * 1024).position(7);
        List<RangeRequest> requests = List.of(RangeRequest.of(range, target));

        try (GoogleCloudStorageRangeReader reader = new GoogleCloudStorageRangeReader(
                storage, gcsEmulator.url(), BUCKET_NAME, OBJECT_NAME, Optional.empty(), fourPieces)) {
            BatchReadResult result = reader.readRanges(requests);

            assertThat(result.bytesRead(0)).isEqualTo(30 * 1024);
            assertThat(result.fetches()).isEqualTo(4);
            assertThat(target.position()).isEqualTo(7 + 30 * 1024);
            ByteBuffer expected = reader.readRange(range).flip();
            assertThat(target.slice(7, 30 * 1024)).isEqualTo(expected);
        }
    }
}
