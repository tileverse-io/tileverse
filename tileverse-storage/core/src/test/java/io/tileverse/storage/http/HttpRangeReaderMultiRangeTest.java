/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import static com.github.tomakehurst.wiremock.client.WireMock.aResponse;
import static com.github.tomakehurst.wiremock.client.WireMock.equalTo;
import static com.github.tomakehurst.wiremock.client.WireMock.get;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.headRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.matching;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.core.WireMockConfiguration.wireMockConfig;
import static io.tileverse.storage.RangeReaderTestSupport.counts;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.MappingBuilder;
import com.github.tomakehurst.wiremock.client.ResponseDefinitionBuilder;
import com.github.tomakehurst.wiremock.extension.ResponseDefinitionTransformerV2;
import com.github.tomakehurst.wiremock.http.ResponseDefinition;
import com.github.tomakehurst.wiremock.junit5.WireMockExtension;
import com.github.tomakehurst.wiremock.stubbing.ServeEvent;
import io.tileverse.io.ByteBufferPool;
import io.tileverse.storage.BatchReadResult;
import io.tileverse.storage.RangeReader;
import io.tileverse.storage.RangeReaderTestSupport;
import io.tileverse.storage.RangeRequest;
import io.tileverse.storage.StorageException;
import io.tileverse.storage.TransientStorageException;
import io.tileverse.storage.batch.BatchExecutors;
import io.tileverse.storage.batch.BatchSettings;
import io.tileverse.storage.batch.CoalescingPolicy;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalInt;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.MockedStatic;

/**
 * Batched-read tests for {@link HttpRangeReader} against stubbed multi-range responses: multipart routing, part
 * reordering and coalescing, the 200 and single-range 206 fallbacks, and 416 semantics.
 */
class HttpRangeReaderMultiRangeTest {

    private static final String TEST_PATH = "/multi-range.bin";
    private static final int FILE_SIZE = 1_000_000;
    private static final String BOUNDARY = "RANGE_PART";

    private static final String OTHER_PATH = "/other.bin";
    private static final String MULTI_RANGE = "bytes=.*,.*";
    private static final long[][] TWO_RANGES = {{0, 100}, {600_000, 200}};

    /**
     * Fetches of at most 1000 bytes. The second and the third range of {@link #TWO_GROUPS} overlap, and cannot travel
     * in one group.
     */
    private static final BatchSettings SMALL_FETCHES = new BatchSettings(1_000, 1_000, 8);

    private static final long[][] TWO_GROUPS = {{0, 100}, {5_000, 1_500}, {5_500, 1_500}, {600_000, 100}};
    private static final String FIRST_GROUP = "bytes=0-99,5000-6499";
    private static final String SECOND_GROUP = "bytes=5500-6999,600000-600099";

    /** Four slots, and pieces of at least 1000 bytes for the requests longer than that. */
    private static final BatchSettings SMALL_PIECES = new BatchSettings(0, 1_000, OptionalInt.of(4), 1_000);

    /** Under {@link #SMALL_PIECES} the second range is read in three pieces, and the first one fits in a group. */
    private static final long[][] SMALL_AND_LARGE = {{0, 100}, {10_000, 4_000}};

    private static final String SMALL_AND_FIRST_PIECE = "bytes=0-99,10000-11332";
    private static final int TARGET_POSITION = 7;

    private final HoldUntilReleased holdUntilReleased = new HoldUntilReleased();

    // Loopback only: a wildcard socket may share its port with an IPv4 listener of another process, and that
    // listener then receives the requests.
    @RegisterExtension
    WireMockExtension wm = WireMockExtension.newInstance()
            .options(wireMockConfig().dynamicPort().bindAddress("127.0.0.1").extensions(holdUntilReleased))
            .build();

    private RangeReader reader;

    @BeforeEach
    void createReader() {
        URI uri = uriOf(TEST_PATH);
        HttpOrigins.processWide().forget(uri);
        reader = RangeReaderTestSupport.httpReader(uri);
    }

    // a later test of this process may get the same port
    @AfterEach
    void closeReader() throws IOException {
        reader.close();
        HttpOrigins.processWide().forget(uriOf(TEST_PATH));
    }

    private URI uriOf(String path) {
        return URI.create("http://localhost:" + wm.getPort() + path);
    }

    private static byte byteAt(long offset) {
        return (byte) (offset % 251);
    }

    private static byte[] slice(long offset, int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < length; i++) {
            data[i] = byteAt(offset + i);
        }
        return data;
    }

    /** Builds a multipart/byteranges body; each part row is {offset, length}. */
    private static byte[] multipartBody(long[][] parts) throws IOException {
        return multipartBody(parts, String.valueOf(FILE_SIZE));
    }

    /**
     * Builds a multipart/byteranges body giving {@code total} as the object size, {@code *} for unknown; each part row
     * is {offset, length}.
     */
    private static byte[] multipartBody(long[][] parts, String total) throws IOException {
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        for (long[] part : parts) {
            long first = part[0];
            long last = part[0] + part[1] - 1;
            body.write(("--" + BOUNDARY + "\r\n"
                            + "Content-Type: application/octet-stream\r\n"
                            + "Content-Range: bytes " + first + "-" + last + "/" + total + "\r\n"
                            + "\r\n")
                    .getBytes(StandardCharsets.ISO_8859_1));
            body.write(slice(first, (int) part[1]));
            body.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
        }
        body.write(("--" + BOUNDARY + "--\r\n").getBytes(StandardCharsets.ISO_8859_1));
        return body.toByteArray();
    }

    private static ResponseDefinitionBuilder multipartResponse(byte[] body) {
        return aResponse()
                .withStatus(206)
                .withHeader("Content-Type", "multipart/byteranges; boundary=" + BOUNDARY)
                .withHeader("ETag", "\"multi-range-fixture\"")
                .withBody(body);
    }

    private static List<RangeRequest> batchOf(long[][] ranges) {
        List<RangeRequest> requests = new ArrayList<>();
        for (long[] range : ranges) {
            requests.add(RangeRequest.of(range[0], (int) range[1], ByteBuffer.allocate((int) range[1])));
        }
        return requests;
    }

    private static void assertContents(List<RangeRequest> requests, int[] counts) {
        assertContents(requests, counts, FILE_SIZE);
    }

    private static void assertContents(List<RangeRequest> requests, int[] counts, long objectSize) {
        for (int i = 0; i < requests.size(); i++) {
            RangeRequest request = requests.get(i);
            long offset = request.range().offset();
            int expected = (int) Math.max(0, Math.min(request.range().length(), objectSize - offset));
            assertThat(counts[i]).as("bytes for entry " + i).isEqualTo(expected);
            ByteBuffer target = request.target().duplicate().flip();
            assertThat(target.remaining()).as("entry " + i).isEqualTo(expected);
            for (int b = 0; b < expected; b++) {
                assertThat(target.get(b)).as("byte " + b + " of entry " + i).isEqualTo(byteAt(offset + b));
            }
        }
    }

    @Test
    void farApartRangesTravelInOneMultipartGet() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}, {600_000, 200}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)));
        wm.verify(0, headRequestedFor(urlEqualTo(TEST_PATH)));
        assertThat(reader.size()).hasValue(FILE_SIZE);
        wm.verify(0, headRequestedFor(urlEqualTo(TEST_PATH)));
        assertThat(result.fetches()).as("one multi-range GET").isEqualTo(1);
        assertThat(result.bytesRequested()).isEqualTo(300);
        assertThat(result.bytesTransferred()).as("the two parts' payload").isEqualTo(300);
        assertThat(result.bytesFromCache()).isZero();
    }

    @Test
    void reorderedPartsRouteByContentRange() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{600_000, 200}, {0, 100}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
    }

    @Test
    void serverCoalescedPartsCoverSeveralFetches() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,300000-300099"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 300_100}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {300_000, 100}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(1);
        assertThat(result.bytesTransferred())
                .as("the server sent one part spanning both fetches and the gap between them")
                .isEqualTo(300_100);
    }

    @Test
    void singleRange206CoveringTheGroupScattersWithSkips() {
        byte[] span = slice(0, 600_200);
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Range", "bytes 0-600199/" + FILE_SIZE)
                        .withBody(span)));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
    }

    /**
     * A single-range body ending before the end of its Content-Range fails the batch, like a truncated multipart body.
     */
    @Test
    void singleRange206EndingBeforeItsContentRangeFailsTheBatch() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Range", "bytes 0-600199/" + FILE_SIZE)
                        .withBody(slice(0, 600_100))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        assertThatThrownBy(() -> reader.readRanges(requests)).isInstanceOf(TransientStorageException.class);
    }

    @Test
    void http200FlipsTheReaderToPerFetchGets() {
        stubSingleRangeGets();
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withBody(slice(0, 1000))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);

        List<RangeRequest> second = batchOf(new long[][] {{0, 100}, {600_000, 200}});
        assertContents(second, counts(reader.readRanges(second)));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
    }

    /** A 200 to a group past the end of the object is no refusal: the reader keeps sending multi-range GETs. */
    @Test
    void groupPastTheEndAnsweredWhole() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=5000-5009,600000-600009"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Length", "1000")
                        .withBody(slice(0, 1000))));
        stubMultiRangeGet(new long[][] {{0, 100}, {600_000, 200}}, new long[][] {{0, 100}, {600_000, 200}});
        List<RangeRequest> pastTheEnd = batchOf(new long[][] {{5_000, 10}, {600_000, 10}});

        BatchReadResult result = reader.readRanges(pastTheEnd);

        assertThat(counts(result)).containsExactly(0, 0);
        assertThat(result.fetches()).as("one multi-range GET").isEqualTo(1);
        List<RangeRequest> next = batchOf(new long[][] {{0, 100}, {600_000, 200}});
        assertContents(next, counts(reader.readRanges(next)));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    /** Without a Content-Length, the object size told by an earlier answer decides. */
    @Test
    void groupPastAKnownEnd() throws IOException {
        stubSingleRangeGet(0, 100);
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=2000000-2000009,3000000-3000009"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withBody(slice(0, FILE_SIZE))));
        stubMultiRangeGet(new long[][] {{0, 100}, {600_000, 200}}, new long[][] {{0, 100}, {600_000, 200}});
        reader.readRange(0, 100, ByteBuffer.allocate(100));
        List<RangeRequest> pastTheEnd = batchOf(new long[][] {{2_000_000, 10}, {3_000_000, 10}});

        BatchReadResult result = reader.readRanges(pastTheEnd);

        assertThat(counts(result)).containsExactly(0, 0);
        assertThat(result.fetches()).as("one multi-range GET").isEqualTo(1);
        List<RangeRequest> next = batchOf(new long[][] {{0, 100}, {600_000, 200}});
        assertContents(next, counts(reader.readRanges(next)));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
        wm.verify(0, headRequestedFor(urlEqualTo(TEST_PATH)));
    }

    /** A 200 shorter than the known object is a refusal: the fetches are read with GETs of their own. */
    @Test
    void groupInsideKnownSizeShort() {
        stubSingleRangeGet(0, 100);
        stubSingleRangeGet(5_000, 10);
        stubSingleRangeGet(600_000, 10);
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=5000-5009,600000-600009"))
                .willReturn(aResponse()
                        .withStatus(200)
                        .withHeader("Content-Type", "text/html")
                        .withHeader("Content-Length", "50")
                        .withBody(new byte[50])));
        reader.readRange(0, 100, ByteBuffer.allocate(100));
        List<RangeRequest> requests = batchOf(new long[][] {{5_000, 10}, {600_000, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
        List<RangeRequest> next = batchOf(new long[][] {{5_000, 10}, {600_000, 10}});
        assertContents(next, counts(reader.readRanges(next)));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
    }

    /**
     * Batches answered with the single range {@code 0-99}, leaving out the range {@code 600000-600199} before the end
     * of the object. Each row names a batch and the Range header of its multi-range GET.
     */
    static Stream<Arguments> batchesLeavingOutARangeBeforeTheEnd() {
        return Stream.of(
                Arguments.argumentSet(
                        "only the range before the end",
                        new long[][] {{0, 100}, {600_000, 200}},
                        "bytes=0-99,600000-600199"),
                Arguments.argumentSet(
                        "beside a range past the end",
                        new long[][] {{0, 100}, {600_000, 200}, {2_000_000, 10}},
                        "bytes=0-99,600000-600199,2000000-2000009"));
    }

    @ParameterizedTest
    @MethodSource("batchesLeavingOutARangeBeforeTheEnd")
    void singleRange206LeavingOutARangeBeforeTheEndFallsBackToPerFetchGets(long[][] ranges, String rangeHeader) {
        stubSingleRangeGets();
        stubUnsatisfiableSingleRangeGet(2_000_000, 10);
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo(rangeHeader))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Range", "bytes 0-99/" + FILE_SIZE)
                        .withBody(slice(0, 100))));
        List<RangeRequest> requests = batchOf(ranges);

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
        List<RangeRequest> next = batchOf(new long[][] {{0, 100}, {600_000, 200}});
        assertContents(next, counts(reader.readRanges(next)));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
    }

    /**
     * nginx, Apache httpd, Caddy and lighttpd drop the ranges past the end from a multi-range request and answer the
     * only range left as a plain single-range 206. The range past the end reads as end of file, and the reader keeps
     * sending multi-range GETs.
     */
    @Test
    void singleRange206LeavingOutOnlyRangesPastTheEndKeepsMultiRangeGets() throws IOException {
        stubSingleRangeGets();
        stubUnsatisfiableSingleRangeGet(2_000_000, 10);
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,2000000-2000009"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Range", "bytes 0-99/" + FILE_SIZE)
                        .withBody(slice(0, 100))));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}, {600_000, 200}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {2_000_000, 10}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).as("one multi-range GET").isEqualTo(1);
        List<RangeRequest> next = batchOf(new long[][] {{0, 100}, {600_000, 200}});
        assertContents(next, counts(reader.readRanges(next)));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    @Test
    void groupWide416ReportsZeroWithoutFlippingTheReader() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", matching("bytes=.*,.*"))
                .willReturn(aResponse().withStatus(416).withHeader("Content-Range", "bytes */" + FILE_SIZE)));
        List<RangeRequest> requests = batchOf(new long[][] {{2_000_000, 10}, {3_000_000, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertThat(counts).containsExactly(0, 0);

        int[] again = counts(reader.readRanges(batchOf(new long[][] {{2_000_000, 10}, {3_000_000, 10}})));
        assertThat(again).containsExactly(0, 0);
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    /**
     * A server may reject the whole set of ranges with a 416 as soon as one of them starts past the end, as Tomcat
     * does. The in-bounds range is read with a GET of its own; the one past the end reads as end of file.
     */
    @Test
    void groupWide416ReadsTheRangesBeforeTheEndWithTheirOwnGet() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,2000000-2000009"))
                .willReturn(aResponse().withStatus(416).withHeader("Content-Range", "bytes */" + FILE_SIZE)));
        stubSingleRangeGet(0, 100);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {2_000_000, 10}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-99")));
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)));
        assertThat(result.fetches())
                .as("the rejected multi-range GET and the GET of the in-bounds range")
                .isEqualTo(2);
        assertThat(result.bytesTransferred()).isEqualTo(100);
    }

    @Test
    void groupWide416WithoutAKnownSizeReadsEveryRangeWithItsOwnGet() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,2000000-2000009"))
                .willReturn(aResponse().withStatus(416)));
        stubSingleRangeGet(0, 100);
        stubUnsatisfiableSingleRangeGet(2_000_000, 10);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {2_000_000, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-99")));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=2000000-2000009")));
    }

    @Test
    void groupWide416WithoutContentRangeUsesTheSizeAlreadyKnown() {
        stubSingleRangeGet(0, 100);
        reader.readRange(0, 100, ByteBuffer.allocate(100));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,2000000-2000009"))
                .willReturn(aResponse().withStatus(416)));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {2_000_000, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-99")));
        wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=2000000-2000009")));
        wm.verify(0, headRequestedFor(urlEqualTo(TEST_PATH)));
    }

    @Test
    void unsatisfiablePartsAreOmittedAndReportZero() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,1500000-1500009"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {1_500_000, 10}});

        int[] counts = counts(reader.readRanges(requests));

        assertThat(counts[0]).isEqualTo(100);
        assertThat(counts[1]).isZero();
        assertContents(requests, counts);
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    /**
     * Batches planning a fetch of 0-99 and a fetch of 600000-600199, the second one landing straight in its target or
     * merging two nearby requests.
     */
    static Stream<Arguments> batchesWithASecondFetch() {
        return Stream.of(
                Arguments.argumentSet("direct fetch", (Object) new long[][] {{0, 100}, {600_000, 200}}),
                Arguments.argumentSet("merged fetch", (Object) new long[][] {{0, 100}, {600_000, 100}, {600_150, 50}}));
    }

    @ParameterizedTest
    @MethodSource("batchesWithASecondFetch")
    void satisfiableRangeMissingFromTheMultipartAnswerIsReadWithItsOwnGet(long[][] ranges) throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}}))));
        stubSingleRangeGet(600_000, 200);
        List<RangeRequest> requests = batchOf(ranges);

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=600000-600199")));
        assertThat(result.fetches())
                .as("the multi-range GET and the GET of the missing range")
                .isEqualTo(2);
        assertThat(result.bytesTransferred())
                .as("the part payload and the missing range")
                .isEqualTo(300);
    }

    /**
     * Parts of which none holds the fetch {@code 0-99} of a 1,000,000-byte object whole, as allowed by RFC 9110 section
     * 15.3.7. Each row names a batch and the parts answering its multi-range GET of {@code 0-99,600000-600199}.
     */
    static Stream<Arguments> partsCuttingAFetchShort() {
        return Stream.of(
                Arguments.argumentSet(
                        "part ending inside the fetch",
                        new long[][] {{0, 100}, {600_000, 200}},
                        new long[][] {{0, 50}, {600_000, 200}}),
                Arguments.argumentSet(
                        "fetch split into two parts",
                        new long[][] {{0, 100}, {600_000, 200}},
                        new long[][] {{0, 50}, {50, 50}, {600_000, 200}}),
                Arguments.argumentSet(
                        "merged fetch cut before its second request",
                        new long[][] {{0, 50}, {60, 40}, {600_000, 200}},
                        new long[][] {{0, 55}, {600_000, 200}}));
    }

    @ParameterizedTest
    @MethodSource("partsCuttingAFetchShort")
    void fetchCutShortBeforeTheEndIsReadWithItsOwnGet(long[][] ranges, long[][] parts) throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(parts))));
        stubSingleRangeGet(0, 100);
        List<RangeRequest> requests = batchOf(ranges);

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-99")));
        assertThat(result.fetches())
                .as("the multi-range GET and the GET of the fetch cut short")
                .isEqualTo(2);
    }

    /** A fetch cut short by one part needs no GET of its own when a later part of the answer holds it whole. */
    @Test
    void fetchAnsweredWholeByALaterPartNeedsNoExtraGet() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 50}, {0, 100}, {600_000, 200}}))));
        stubSingleRangeGet(0, 100);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).as("one multi-range GET").isEqualTo(1);
        wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-99")));
    }

    /**
     * The GET of a fetch missing from the multipart answer is answered in part and completed by a GET of the rest. The
     * fetch count leaves the completing GET out.
     */
    @Test
    void missingFetchAnsweredInPartIsCompletedByAGetOfTheRest() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}}))));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=600000-600199"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Range", "bytes 600000-600099/" + FILE_SIZE)
                        .withBody(slice(600_000, 100))));
        stubSingleRangeGet(600_100, 100);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=600000-600199")));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=600100-600199")));
        wm.verify(3, getRequestedFor(urlEqualTo(TEST_PATH)));
        assertThat(result.fetches())
                .as("the multi-range GET and the GET of the missing fetch")
                .isEqualTo(2);
        assertThat(result.bytesTransferred())
                .as("the part payload and the missing fetch")
                .isEqualTo(300);
    }

    /**
     * Each row names an answer telling that an object of unknown size ends before the rest of a fetch. A server may
     * ignore a range past the end of the object and answer the whole object.
     */
    static Stream<Arguments> answersToTheRestPastTheEnd() {
        return Stream.of(
                Arguments.argumentSet("416", aResponse().withStatus(416)),
                Arguments.argumentSet(
                        "200 with the whole object", aResponse().withStatus(200).withBody(slice(0, FILE_SIZE))));
    }

    /**
     * With the object size unknown, a part ending before the end of its fetch holds the fetch in part, even when the
     * object ends there: the fetch is read with a GET of its own, and the answer to the GET of the rest ends it.
     */
    @ParameterizedTest
    @MethodSource("answersToTheRestPastTheEnd")
    void fetchStraddlingTheEndOfAnObjectOfUnknownSizeEndsWithTheObject(ResponseDefinitionBuilder rest)
            throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,999950-1000049"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}, {999_950, 50}}, "*"))));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=999950-1000049"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Range", "bytes 999950-999999/*")
                        .withBody(slice(999_950, 50))));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=1000000-1000049"))
                .willReturn(rest));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {999_950, 100}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=999950-1000049")));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=1000000-1000049")));
        wm.verify(3, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    @Test
    void repeatedPartWritesItsFetchOnce() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-99,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 100}, {0, 100}, {600_000, 200}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        int[] counts = counts(reader.readRanges(requests));

        assertContents(requests, counts);
    }

    /**
     * A negative gap disables merging: the reader routes the whole batch through the template, one GET per planned
     * fetch, never attempting a multi-range GET.
     */
    @Test
    void negativeGapRoutesThroughPerFetchGets() {
        stubSingleRangeGets();
        BatchSettings noMerging = new BatchSettings(-1, CoalescingPolicy.DEFAULT_MAX_FETCH_BYTES, 8);
        URI uri = URI.create("http://localhost:" + wm.getPort() + TEST_PATH);
        try (HttpRangeReader unmerged =
                new HttpRangeReader(uri, HttpClient.newHttpClient(), HttpAuthentication.NONE, noMerging)) {
            List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

            int[] counts = counts(unmerged.readRanges(requests));

            assertContents(requests, counts);
            wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", matching("bytes=.*,.*")));
        }
    }

    /**
     * Requests overlapping beyond a 1000-byte fetch cap plan into overlapping fetches. Each row names a batch and the
     * parts of a server answering all its ranges in one multi-range GET. The reader must never send that combined GET.
     */
    static Stream<Arguments> overlappingFetches() {
        return Stream.of(
                Arguments.argumentSet(
                        "overlapping requests, coalesced answer",
                        new long[][] {{0, 600}, {300, 800}},
                        new long[][] {{0, 1100}}),
                Arguments.argumentSet(
                        "overlapping requests, parts in reverse order",
                        new long[][] {{0, 600}, {300, 800}},
                        new long[][] {{300, 800}, {0, 600}}),
                Arguments.argumentSet(
                        "duplicate requests above the cap, one part per range",
                        new long[][] {{0, 1500}, {0, 1500}},
                        new long[][] {{0, 1500}, {0, 1500}}),
                Arguments.argumentSet(
                        "duplicate requests above the cap, coalesced answer",
                        new long[][] {{0, 1500}, {0, 1500}},
                        new long[][] {{0, 1500}}),
                Arguments.argumentSet(
                        "request inside an oversized one, coalesced answer",
                        new long[][] {{0, 1500}, {200, 100}},
                        new long[][] {{0, 1500}}));
    }

    @ParameterizedTest
    @MethodSource("overlappingFetches")
    void overlappingFetchesReadTheirOwnBytes(long[][] ranges, long[][] combinedAnswer) throws IOException {
        String combinedRangeHeader = stubMultiRangeGet(ranges, combinedAnswer);
        for (long[] range : ranges) {
            stubSingleRangeGet(range[0], (int) range[1]);
        }
        BatchSettings smallFetches = new BatchSettings(1000, 1000, 8);
        URI uri = URI.create("http://localhost:" + wm.getPort() + TEST_PATH);
        try (HttpRangeReader capped =
                new HttpRangeReader(uri, HttpClient.newHttpClient(), HttpAuthentication.NONE, smallFetches)) {
            List<RangeRequest> requests = batchOf(ranges);

            int[] counts = counts(capped.readRanges(requests));

            assertContents(requests, counts);
            wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo(combinedRangeHeader)));
        }
    }

    /**
     * Two groups (102 fetches, cap 100): the first succeeds as multipart and scatters, the second gets a 200 once the
     * first one was sent. Only the two fetches of the second group get a GET of their own. Another read of the first
     * group would leave twice the bytes in its targets and fail the content assertions.
     */
    @Test
    @Timeout(30)
    void refusalWritesNoTargetTwice() throws IOException {
        int fetchCount = 102;
        long stride = 300_000L;
        long[][] ranges = new long[fetchCount][];
        StringBuilder firstGroupSpecs = new StringBuilder("bytes=");
        long[][] firstGroupParts = new long[100][];
        for (int i = 0; i < fetchCount; i++) {
            ranges[i] = new long[] {i * stride, 10};
            if (i < 100) {
                if (i > 0) {
                    firstGroupSpecs.append(',');
                }
                firstGroupSpecs.append(i * stride).append('-').append(i * stride + 9);
                firstGroupParts[i] = ranges[i];
            }
        }
        String secondGroupSpecs = "bytes=30000000-30000009,30300000-30300009";

        // constant-content fixture: any correct read yields bytes of 7; a position bug shows as extra bytes
        byte[] constantTen = new byte[10];
        Arrays.fill(constantTen, (byte) 7);
        ByteArrayOutputStream firstBody = new ByteArrayOutputStream();
        for (long[] part : firstGroupParts) {
            firstBody.write(("--" + BOUNDARY + "\r\n" + "Content-Range: bytes " + part[0] + "-" + (part[0] + 9) + "/"
                            + (40_000_000L) + "\r\n" + "\r\n")
                    .getBytes(StandardCharsets.ISO_8859_1));
            firstBody.write(constantTen);
            firstBody.write("\r\n".getBytes(StandardCharsets.ISO_8859_1));
        }
        firstBody.write(("--" + BOUNDARY + "--\r\n").getBytes(StandardCharsets.ISO_8859_1));

        // ORDER MATTERS: WireMock picks the most recently added matching stub; register the generic
        // single-range stub first and the specific stubs after it
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", matching("bytes=\\d+-\\d+"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withBody(constantTen)));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo(firstGroupSpecs.toString()))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "multipart/byteranges; boundary=" + BOUNDARY)
                        .withBody(firstBody.toByteArray())
                        .withTransformer(HoldUntilReleased.NAME, HoldUntilReleased.RELEASE, true)));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo(secondGroupSpecs))
                .willReturn(wholeObject().withTransformers(HoldUntilReleased.NAME)));

        List<RangeRequest> requests = batchOf(ranges);
        BatchReadResult result = reader.readRanges(requests);

        int[] counts = counts(result);
        assertThat(result.fetches())
                .as("the GETs of the two groups and of the last two fetches")
                .isEqualTo(4);

        for (int i = 0; i < fetchCount; i++) {
            assertThat(counts[i]).as("bytes for entry " + i).isEqualTo(10);
            ByteBuffer target = requests.get(i).target().duplicate().flip();
            assertThat(target.remaining()).as("no double write on entry " + i).isEqualTo(10);
            for (int b = 0; b < 10; b++) {
                assertThat(target.get(b)).isEqualTo((byte) 7);
            }
        }
    }

    // Cloudflare R2 answers a multi-range GET this way
    @Test
    void badRequestIsARefusal() {
        stubTheTwoRanges(aResponse().withStatus(400).withBody("<!doctype html>"));
        stubSingleRangeGets();

        assertReads(reader, TWO_RANGES);
        assertReads(reader, TWO_RANGES);

        verifyMultiRangeGets(1, TEST_PATH);
    }

    @Test
    void badRequestToOneRangeFailsTheBatch() {
        wm.stubFor(get(urlEqualTo(TEST_PATH)).willReturn(aResponse().withStatus(400)));
        List<RangeRequest> requests = batchOf(TWO_RANGES);

        assertThatThrownBy(() -> reader.readRanges(requests))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("status code: 400");
    }

    @Test
    void refusalIsKnownToOtherReaders() throws IOException {
        stubTheTwoRanges(TEST_PATH, wholeObject());
        stubSingleRangeGets(TEST_PATH);
        stubSingleRangeGets(OTHER_PATH);
        reader.readRanges(batchOf(TWO_RANGES));

        try (RangeReader other = RangeReaderTestSupport.httpReader(uriOf(OTHER_PATH))) {
            assertReads(other, TWO_RANGES);
        }

        verifyMultiRangeGets(1, TEST_PATH);
        verifyMultiRangeGets(0, OTHER_PATH);
    }

    @Test
    void mixedServerKeepsMultiRange() throws IOException {
        stubTheTwoRanges(OTHER_PATH, multipartResponse(multipartBody(TWO_RANGES)));
        stubTheTwoRanges(TEST_PATH, wholeObject());
        stubSingleRangeGets(TEST_PATH);

        try (RangeReader other = RangeReaderTestSupport.httpReader(uriOf(OTHER_PATH))) {
            assertReads(other, TWO_RANGES);
            assertReads(reader, TWO_RANGES);
            assertReads(other, TWO_RANGES);
            assertReads(reader, TWO_RANGES);
        }

        verifyMultiRangeGets(2, OTHER_PATH);
        verifyMultiRangeGets(1, TEST_PATH);
    }

    @Test
    void multiRangeIsTriedAgainLater() {
        stubTheTwoRanges(TEST_PATH, wholeObject());
        stubSingleRangeGets(TEST_PATH);
        AtomicLong clock = new AtomicLong();
        HttpOrigin origin = originWithOnePermit(clock::get);

        try (HttpRangeReader patient = readerUnder(origin, BatchSettings.httpDefaults())) {
            assertReads(patient, TWO_RANGES);
            clock.addAndGet(MultiRangeSupport.REFUSAL_LIFETIME.toNanos());
            assertReads(patient, TWO_RANGES);
        }

        verifyMultiRangeGets(2, TEST_PATH);
    }

    // a server without multi-range support may answer a single range too
    @Test
    void oneFetchIsNoProofOfSupport() {
        stubRangeGet(TEST_PATH, "bytes=0-99,2000000-2000009", singleRange(0, 100));
        stubTheTwoRanges(wholeObject());
        stubSingleRangeGets();
        HttpOrigin origin = originWithOnePermit();

        try (HttpRangeReader limited = readerUnder(origin)) {
            assertReads(limited, new long[][] {{0, 100}, {2_000_000, 10}});
            assertReads(limited, TWO_RANGES);
        }

        assertThat(origin.multiRange().refusalFor(uriOf(OTHER_PATH))).isPresent();
    }

    // the body is cut inside the third fetch: the server has proven its support by then
    @Test
    void twoFetchesReadAreProofOfSupport() throws IOException {
        long[][] ranges = {{0, 100}, {300_000, 100}, {600_000, 100}};
        byte[] body = multipartBody(ranges);
        byte[] cutBody = Arrays.copyOf(body, body.length - 50);
        stubRangeGet(TEST_PATH, "bytes=0-99,300000-300099,600000-600099", multipartResponse(cutBody));
        HttpOrigin origin = originWithOnePermit();
        List<RangeRequest> requests = batchOf(ranges);

        try (HttpRangeReader limited = readerUnder(origin)) {
            assertThatThrownBy(() -> limited.readRanges(requests)).isInstanceOf(TransientStorageException.class);
        }

        origin.multiRange().refused(uriOf(TEST_PATH), HttpClient.Version.HTTP_1_1);
        assertThat(origin.multiRange().refusalFor(uriOf(OTHER_PATH))).isEmpty();
    }

    // the 200 waits for the GET of the second group, because a known refusal would keep that group from being sent
    @Test
    @Timeout(30)
    void refusalKeepsTheOtherGroups() throws IOException {
        stubRangeGet(TEST_PATH, FIRST_GROUP, wholeObject().withTransformers(HoldUntilReleased.NAME));
        stubRangeGet(
                TEST_PATH,
                SECOND_GROUP,
                multipartResponse(multipartBody(new long[][] {{5_500, 1_500}, {600_000, 100}}))
                        .withTransformer(HoldUntilReleased.NAME, HoldUntilReleased.RELEASE, true));
        stubSingleRangeGet(0, 100);
        stubSingleRangeGet(5_000, 1_500);
        List<RangeRequest> requests = batchOf(TWO_GROUPS);

        BatchReadResult result;
        try (HttpRangeReader capped = readerWith(SMALL_FETCHES)) {
            result = capped.readRanges(requests);
        }

        assertContents(requests, counts(result));
        wm.verify(4, getRequestedFor(urlEqualTo(TEST_PATH)));
        wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=5500-6999")));
        wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=600000-600099")));
        assertThat(result.fetches())
                .as("the GETs of the two groups and of the two refused fetches")
                .isEqualTo(4);
        assertThat(result.bytesTransferred()).as("nothing is read twice").isEqualTo(3_200);
    }

    @Test
    void knownRefusalStopsTheNextGroups() {
        stubRangeGet(TEST_PATH, FIRST_GROUP, wholeObject());
        stubEachRangeOfTheTwoGroups();
        BatchSettings oneGroupAtATime = new BatchSettings(1_000, 1_000, 1);
        AtomicInteger requestsBuilt = new AtomicInteger();
        HttpAuthentication countingRequests = (client, request) -> {
            requestsBuilt.incrementAndGet();
            return request;
        };
        List<RangeRequest> requests = batchOf(TWO_GROUPS);

        BatchReadResult result;
        try (HttpRangeReader sequential =
                new HttpRangeReader(uriOf(TEST_PATH), HttpClient.newHttpClient(), countingRequests, oneGroupAtATime)) {
            result = sequential.readRanges(requests);
        }

        assertContents(requests, counts(result));
        verifyMultiRangeGets(1, TEST_PATH);
        wm.verify(5, getRequestedFor(urlEqualTo(TEST_PATH)));
        assertThat(result.fetches()).as("the refused GET and one GET per fetch").isEqualTo(5);
        assertThat(requestsBuilt).as("none for the group left unsent").hasValue(5);
    }

    // one request at a time: a group waits for the permit while the other one is refused
    @Test
    @Timeout(30)
    void refusalDuringTheWaitCounts() throws Exception {
        stubRangeGet(TEST_PATH, FIRST_GROUP, wholeObject().withTransformers(HoldUntilReleased.NAME));
        stubRangeGet(TEST_PATH, SECOND_GROUP, wholeObject().withTransformers(HoldUntilReleased.NAME));
        stubEachRangeOfTheTwoGroups();
        HttpOrigin origin = originWithOnePermit();
        List<RangeRequest> requests = batchOf(TWO_GROUPS);

        BatchReadResult result;
        try (HttpRangeReader limited = readerUnder(origin, SMALL_FETCHES)) {
            CompletableFuture<BatchReadResult> read = CompletableFuture.supplyAsync(() -> limited.readRanges(requests));
            await().until(() -> origin.limit().waiting() == 1);
            holdUntilReleased.release();
            result = read.get(20, TimeUnit.SECONDS);
        }

        assertContents(requests, counts(result));
        verifyMultiRangeGets(1, TEST_PATH);
        assertThat(result.fetches()).isEqualTo(5);
        assertThat(origin.limit().available()).as("the group left unsent").isEqualTo(1);
    }

    /** Each row is the parallelism of the batch executor and the slots of a batch without multi-range GETs. */
    static Stream<Arguments> slotsPerParallelism() {
        return Stream.of(
                Arguments.of(4, 8),
                Arguments.of(8, 8),
                Arguments.of(16, 16),
                Arguments.of(200, 32),
                Arguments.of(Integer.MAX_VALUE, 32));
    }

    @ParameterizedTest
    @MethodSource("slotsPerParallelism")
    void slotsFollowThePool(int parallelism, int expectedSlots) {
        assertThat(HttpRangeReader.slotsWithoutMultiRange(parallelism)).isEqualTo(expectedSlots);
    }

    @Test
    void refusalOverHttp2RaisesTheSlots() {
        stubTheTwoRanges(wholeObject());
        stubSingleRangeGets();

        try (HttpRangeReader unset = readerWith(BatchSettings.httpDefaults())) {
            assertThat(unset.maxConcurrentFetches()).isEqualTo(8);
            assertReads(unset, TWO_RANGES);
            assertThat(unset.maxConcurrentFetches()).isEqualTo(slotsOfThisProcess());
        }
    }

    // eight GETs are answered once the ninth one arrives: a batch keeping its eight slots would fail
    @Test
    @Timeout(30)
    void refusedBatchGetsTheSlots() {
        assumeThat(slotsOfThisProcess()).isGreaterThan(8);
        long[][] ranges = new long[9][];
        for (int i = 0; i < 8; i++) {
            ranges[i] = new long[] {i * 100_000L, 100};
            stubRangeGet(
                    TEST_PATH,
                    "bytes=" + ranges[i][0] + "-" + (ranges[i][0] + 99),
                    singleRange(ranges[i][0], 100).withTransformers(HoldUntilReleased.NAME));
        }
        ranges[8] = new long[] {800_000, 100};
        stubRangeGet(
                TEST_PATH,
                "bytes=800000-800099",
                singleRange(800_000, 100).withTransformer(HoldUntilReleased.NAME, HoldUntilReleased.RELEASE, true));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", matching(MULTI_RANGE))
                .willReturn(wholeObject()));
        BatchSettings unsetWithoutGaps =
                new BatchSettings(0, 1_000, OptionalInt.empty(), BatchSettings.HTTP_MIN_PIECE_BYTES);

        try (HttpRangeReader unset = readerWith(unsetWithoutGaps)) {
            assertReads(unset, ranges);
        }

        verifyMultiRangeGets(1, TEST_PATH);
    }

    @Test
    void http1ServerKeepsEightSlots() {
        WireMockServer http1 = new WireMockServer(
                wireMockConfig().dynamicPort().bindAddress("127.0.0.1").http2PlainDisabled(true));
        try {
            http1.start();
            http1.stubFor(rangeGet(TEST_PATH, "bytes=0-99,600000-600199", wholeObject()));
            http1.stubFor(rangeGet(TEST_PATH, "bytes=0-99", singleRange(0, 100)));
            http1.stubFor(rangeGet(TEST_PATH, "bytes=600000-600199", singleRange(600_000, 200)));

            assertRefusalOverHttp1KeepsEightSlots(URI.create("http://localhost:" + http1.port() + TEST_PATH));
        } finally {
            http1.stop();
        }
    }

    private static void assertRefusalOverHttp1KeepsEightSlots(URI uri) {
        HttpClient client = HttpClient.newHttpClient();
        HttpOrigin origin = originWithOnePermit();

        try (HttpRangeReader unset =
                new HttpRangeReader(uri, client, HttpAuthentication.NONE, BatchSettings.httpDefaults(), origin)) {
            assertReads(unset, TWO_RANGES);

            assertThat(refusalVersion(origin, uri)).isEqualTo(HttpClient.Version.HTTP_1_1);
            assertThat(unset.maxConcurrentFetches()).isEqualTo(8);
        }
    }

    @Test
    void http1ClientKeepsEightSlots() {
        stubTheTwoRanges(wholeObject());
        stubSingleRangeGets();
        HttpClient http1 =
                HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();
        URI uri = uriOf(TEST_PATH);
        HttpOrigin origin = originWithOnePermit();

        try (HttpRangeReader http2Reader = readerUnder(origin);
                HttpRangeReader http1Reader = new HttpRangeReader(
                        uri, http1, HttpAuthentication.NONE, BatchSettings.httpDefaults(), origin)) {
            assertReads(http2Reader, TWO_RANGES);
            assertReads(http1Reader, TWO_RANGES);

            assertThat(refusalVersion(origin, uri)).isEqualTo(HttpClient.Version.HTTP_2);
            assertThat(http1Reader.maxConcurrentFetches()).isEqualTo(8);
        }
    }

    /** The slots of a batch over HTTP/2 after a refusal, 8 if this process has a small pool of platform threads. */
    private static int slotsOfThisProcess() {
        return HttpRangeReader.slotsWithoutMultiRange(BatchExecutors.parallelism());
    }

    private static HttpClient.Version refusalVersion(HttpOrigin origin, URI uri) {
        return origin.multiRange().refusalFor(uri).orElseThrow().version();
    }

    // the GETs are answered in part: the same answer to a multi-range GET would be a refusal
    @Test
    void groupOfOneIsAPlainGet() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-1499"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Range", "bytes 0-999/" + FILE_SIZE)
                        .withBody(slice(0, 1_000))));
        stubSingleRangeGet(1_000, 500);
        HttpOrigin origin = originWithOnePermit();
        List<RangeRequest> requests = batchOf(new long[][] {{0, 1_500}, {0, 1_500}});

        BatchReadResult result;
        try (HttpRangeReader capped = readerUnder(origin, SMALL_FETCHES)) {
            result = capped.readRanges(requests);
        }

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(2);
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-1499")));
        assertThat(origin.multiRange().refusalFor(uriOf(TEST_PATH))).isEmpty();
    }

    // the first of the three GETs is answered once another one arrives: one GET at a time would fail
    @Test
    @Timeout(30)
    void unansweredFetchesReadTogether() throws IOException {
        long[][] ranges = {{0, 100}, {300_000, 100}, {600_000, 100}, {900_000, 100}};
        stubMultiRangeGet(ranges, new long[][] {{0, 100}});
        stubRangeGet(
                TEST_PATH, "bytes=300000-300099", singleRange(300_000, 100).withTransformers(HoldUntilReleased.NAME));
        for (long offset : new long[] {600_000, 900_000}) {
            stubRangeGet(
                    TEST_PATH,
                    "bytes=" + offset + "-" + (offset + 99),
                    singleRange(offset, 100).withTransformer(HoldUntilReleased.NAME, HoldUntilReleased.RELEASE, true));
        }

        assertReads(reader, ranges);

        wm.verify(4, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    @Test
    void partsLandInJoinedTargets() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-249,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 250}, {600_000, 200}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {150, 100}, {600_000, 200}});

        int[] counts;
        try (MockedStatic<ByteBufferPool> pool = mockStatic(ByteBufferPool.class, CALLS_REAL_METHODS)) {
            counts = counts(reader.readRanges(requests));

            pool.verify(() -> ByteBufferPool.heapBuffer(anyInt()), never());
        }
        assertContents(requests, counts);
    }

    /** One part spanning a joined fetch, its gaps and the next fetch: each fetch reads its own bytes from the part. */
    @Test
    void coalescedPartFeedsJoinedFetches() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-249,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{0, 600_200}}))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {150, 100}, {600_000, 100}, {600_100, 100}});

        BatchReadResult result = reader.readRanges(requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(1);
    }

    @Test
    void singleRangeAnswerFillsJoinedTargets() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-249,600000-600199"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Range", "bytes 0-600199/" + FILE_SIZE)
                        .withBody(slice(0, 600_200))));
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {150, 100}, {600_000, 200}});

        assertContents(requests, counts(reader.readRanges(requests)));
    }

    @Test
    void oneJoinedFetchReadsWithOneGet() {
        stubSingleRangeGet(0, 400);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {100, 100}, {300, 100}});

        BatchReadResult result;
        try (MockedStatic<ByteBufferPool> pool = mockStatic(ByteBufferPool.class, CALLS_REAL_METHODS)) {
            result = reader.readRanges(requests);

            pool.verify(() -> ByteBufferPool.heapBuffer(anyInt()), never());
        }
        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(1);
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-399")));
    }

    @Test
    void unansweredJoinedFetchGetsItsOwnGet() throws IOException {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-249,600000-600199"))
                .willReturn(multipartResponse(multipartBody(new long[][] {{600_000, 200}}))));
        stubSingleRangeGet(0, 250);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {150, 100}, {600_000, 200}});

        assertContents(requests, counts(reader.readRanges(requests)));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-249")));
    }

    /** A server answers the GET of a joined fetch in part: a GET of the rest completes the targets. */
    @Test
    void partialAnswerCompletesJoinedTargets() {
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=0-399"))
                .willReturn(aResponse()
                        .withStatus(206)
                        .withHeader("Content-Type", "application/octet-stream")
                        .withHeader("Content-Range", "bytes 0-149/" + FILE_SIZE)
                        .withBody(slice(0, 150))));
        stubSingleRangeGet(150, 250);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {100, 100}, {300, 100}});

        assertContents(requests, counts(reader.readRanges(requests)));
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=150-399")));
    }

    // Two groups run one at a time: the first settles a joined fetch, then the second gets a 200.
    @Test
    void refusalKeepsJoinedTargets() throws IOException {
        long stride = 2_000;
        List<long[]> ranges = new ArrayList<>(List.of(new long[] {0, 10}, new long[] {20, 10}));
        long[][] firstGroup = new long[100][];
        firstGroup[0] = new long[] {0, 30};
        for (int i = 1; i <= 101; i++) {
            ranges.add(new long[] {i * stride, 10});
            if (i < 100) {
                firstGroup[i] = new long[] {i * stride, 10};
            }
        }
        stubMultiRangeGet(firstGroup, firstGroup);
        stubRangeGet(TEST_PATH, "bytes=200000-200009,202000-202009", wholeObject());
        stubSingleRangeGet(200_000, 10);
        stubSingleRangeGet(202_000, 10);
        BatchSettings oneGroupAtATime = new BatchSettings(1_000, 1_000_000, 1);

        try (HttpRangeReader sequential = readerWith(oneGroupAtATime)) {
            assertReads(sequential, ranges.toArray(long[][]::new));
        }

        wm.verify(0, getRequestedFor(urlEqualTo(TEST_PATH)).withHeader("Range", equalTo("bytes=0-29")));
    }

    @Test
    void largeRequestIsReadInPieces() {
        stubPieces(0, 4_000, 4);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 4_000}});

        BatchReadResult result = readWith(SMALL_PIECES, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).as("one per piece").isEqualTo(4);
        assertThat(result.bytesTransferred()).isEqualTo(4_000);
        verifyMultiRangeGets(0, TEST_PATH);
        wm.verify(4, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    // 3000 bytes over 2 slots: a group closes at 1500 bytes
    @Test
    void groupsCloseByBytes() throws IOException {
        long[][] firstGroup = {{0, 500}, {10_000, 500}, {20_000, 500}};
        long[][] secondGroup = {{30_000, 500}, {40_000, 500}, {50_000, 500}};
        stubMultiRangeGet(firstGroup, firstGroup);
        stubMultiRangeGet(secondGroup, secondGroup);
        BatchSettings twoSlots = new BatchSettings(0, 1_000, OptionalInt.of(2), 1_000);
        List<RangeRequest> requests = new ArrayList<>(batchOf(firstGroup));
        requests.addAll(batchOf(secondGroup));

        BatchReadResult result = readWith(twoSlots, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(2);
        wm.verify(2, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    @Test
    void smallBatchStaysOneGet() throws IOException {
        long objectSize = 30_000_000;
        long[][] tiles = new long[100][];
        for (int i = 0; i < tiles.length; i++) {
            tiles[i] = new long[] {i * 300_000L, 1_024};
        }
        byte[] body = multipartBody(tiles, String.valueOf(objectSize));
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", matching(MULTI_RANGE))
                .willReturn(multipartResponse(body)));
        List<RangeRequest> requests = batchOf(tiles);

        BatchReadResult result = readWith(BatchSettings.httpDefaults(), requests);

        assertContents(requests, counts(result), objectSize);
        assertThat(result.fetches()).isEqualTo(1);
        wm.verify(1, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    static Stream<Arguments> largeTargets() {
        return Stream.of(
                Arguments.argumentSet("heap", ByteBuffer.allocate(4_010)),
                Arguments.argumentSet("direct", ByteBuffer.allocateDirect(4_010)));
    }

    @ParameterizedTest
    @MethodSource("largeTargets")
    void aPieceTravelsWithSmallFetches(ByteBuffer largeTarget) throws IOException {
        long[][] smallAndFirstPiece = {{0, 100}, {10_000, 1_333}};
        stubRangeGet(TEST_PATH, SMALL_AND_FIRST_PIECE, multipartResponse(multipartBody(smallAndFirstPiece)));
        stubSingleRangeGet(11_333, 1_333);
        stubSingleRangeGet(12_666, 1_334);
        largeTarget.position(TARGET_POSITION);
        RangeRequest small = RangeRequest.of(0, 100, ByteBuffer.allocate(100));
        RangeRequest large = RangeRequest.of(10_000, 4_000, largeTarget);

        BatchReadResult result = readWith(SMALL_PIECES, List.of(small, large));

        assertThat(counts(result)).containsExactly(100, 4_000);
        assertThat(largeTarget.position()).isEqualTo(TARGET_POSITION + 4_000);
        byte[] landed = new byte[4_000];
        largeTarget.position(TARGET_POSITION).get(landed);
        assertThat(landed).isEqualTo(slice(10_000, 4_000));
        assertThat(result.fetches()).isEqualTo(3);
        wm.verify(3, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    // the first piece ends with the object, and the other two start past its end
    @Test
    void groupedPieceEndsWithTheObject() throws IOException {
        long[][] smallAndLastBytes = {{0, 100}, {999_000, 1_000}};
        stubRangeGet(TEST_PATH, "bytes=0-99,999000-1000332", multipartResponse(multipartBody(smallAndLastBytes)));
        stubUnsatisfiableSingleRangeGet(1_000_333, 1_333);
        stubUnsatisfiableSingleRangeGet(1_001_666, 1_334);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {999_000, 4_000}});

        BatchReadResult result = readWith(SMALL_PIECES, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(3);
    }

    /** Each row names the parts of an answer without the whole first piece of {@link #SMALL_AND_LARGE}. */
    static Stream<Arguments> answersWithoutThePiece() {
        return Stream.of(
                Arguments.argumentSet("left out", (Object) new long[][] {{0, 100}}),
                Arguments.argumentSet("cut short", (Object) new long[][] {{0, 100}, {10_000, 500}}));
    }

    @ParameterizedTest
    @MethodSource("answersWithoutThePiece")
    void unansweredPieceGetsItsOwnGet(long[][] parts) throws IOException {
        stubRangeGet(TEST_PATH, SMALL_AND_FIRST_PIECE, multipartResponse(multipartBody(parts)));
        stubPieces(10_000, 4_000, 3);
        List<RangeRequest> requests = batchOf(SMALL_AND_LARGE);

        BatchReadResult result = readWith(SMALL_PIECES, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).as("the group and the three pieces").isEqualTo(4);
        wm.verify(4, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    @Test
    void refusalReadsNoPieceTwice() {
        stubRangeGet(TEST_PATH, SMALL_AND_FIRST_PIECE, wholeObject());
        stubSingleRangeGet(0, 100);
        stubPieces(10_000, 4_000, 3);
        List<RangeRequest> requests = batchOf(SMALL_AND_LARGE);

        BatchReadResult result = readWith(SMALL_PIECES, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches())
                .as("the refused GET, the small range and the three pieces")
                .isEqualTo(5);
        assertThat(result.bytesTransferred()).as("nothing is read twice").isEqualTo(4_100);
        wm.verify(5, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    /**
     * Each row names a batch with a piece overlapping another fetch, and the number of GETs of each range. No group may
     * hold both of the overlapping fetches.
     */
    static Stream<Arguments> overlappingPieces() {
        return Stream.of(
                Arguments.argumentSet("two large ranges", new long[][] {{0, 4_000}, {1_000, 4_000}}, new int[] {2, 2}),
                Arguments.argumentSet(
                        "a small range and a large one", new long[][] {{0, 900}, {500, 8_000}}, new int[] {1, 3}));
    }

    @ParameterizedTest
    @MethodSource("overlappingPieces")
    void overlappingPiecesTravelApart(long[][] ranges, int[] getsPerRange) {
        for (int i = 0; i < ranges.length; i++) {
            stubPieces(ranges[i][0], (int) ranges[i][1], getsPerRange[i]);
        }
        List<RangeRequest> requests = batchOf(ranges);

        BatchReadResult result = readWith(SMALL_PIECES, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(Arrays.stream(getsPerRange).sum());
        verifyMultiRangeGets(0, TEST_PATH);
    }

    @Test
    void splitsWithMergingDisabled() {
        stubPieces(0, 4_000, 4);
        BatchSettings noMerging = new BatchSettings(-1, 1_000, OptionalInt.of(4), 1_000);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 4_000}});

        BatchReadResult result = readWith(noMerging, requests);

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(4);
        wm.verify(4, getRequestedFor(urlEqualTo(TEST_PATH)));
    }

    // 16 pieces instead of 8, whatever the number of processors of the machine
    @Test
    void knownRefusalRaisesThePieces() {
        int parallelism = 16;
        stubPieces(0, 3_200, parallelism);
        URI uri = uriOf(TEST_PATH);
        HttpOrigins.processWide().of(uri).multiRange().refused(uri, HttpClient.Version.HTTP_2);
        BatchSettings unset = new BatchSettings(0, 1_000, OptionalInt.empty(), 100);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 3_200}});

        BatchReadResult result;
        try (MockedStatic<BatchExecutors> executors = mockStatic(BatchExecutors.class, CALLS_REAL_METHODS)) {
            executors.when(BatchExecutors::parallelism).thenReturn(parallelism);
            result = readWith(unset, requests);
        }

        assertContents(requests, counts(result));
        assertThat(result.fetches()).isEqualTo(parallelism);
    }

    // the last piece starts past the end, and the server ignores its range
    @Test
    void piecesPastTheEndAnsweredWhole() {
        int objectSize = 2_500;
        stubRangeGet(TEST_PATH, "bytes=0-999", singleRange(0, 1_000, objectSize));
        stubRangeGet(TEST_PATH, "bytes=1000-1999", singleRange(1_000, 1_000, objectSize));
        stubRangeGet(TEST_PATH, "bytes=2000-2999", singleRange(2_000, 500, objectSize));
        ResponseDefinitionBuilder whole = aResponse()
                .withStatus(200)
                .withHeader("Content-Length", String.valueOf(objectSize))
                .withBody(slice(0, objectSize));
        stubRangeGet(TEST_PATH, "bytes=3000-3999", whole);
        List<RangeRequest> requests = batchOf(new long[][] {{0, 4_000}});

        BatchReadResult result = readWith(SMALL_PIECES, requests);

        assertThat(counts(result)).containsExactly(2_500);
        assertContents(requests, counts(result), objectSize);
        assertThat(result.fetches()).isEqualTo(4);
    }

    // the failure comes last: the other pieces have landed by then
    @Test
    void failedPieceLeavesThePosition() {
        stubPieces(0, 4_000, 4);
        stubRangeGet(TEST_PATH, "bytes=3000-3999", aResponse().withStatus(500).withFixedDelay(200));
        ByteBuffer target = ByteBuffer.allocate(4_010).position(TARGET_POSITION);
        List<RangeRequest> requests = List.of(RangeRequest.of(0, 4_000, target));

        assertThatThrownBy(() -> readWith(SMALL_PIECES, requests))
                .isInstanceOf(StorageException.class)
                .hasMessageContaining("500");

        assertThat(target.position()).isEqualTo(TARGET_POSITION);
    }

    private BatchReadResult readWith(BatchSettings settings, List<RangeRequest> requests) {
        try (HttpRangeReader tuned = readerWith(settings)) {
            return tuned.readRanges(requests);
        }
    }

    private static void assertReads(RangeReader reader, long[][] ranges) {
        List<RangeRequest> requests = batchOf(ranges);
        assertContents(requests, counts(reader.readRanges(requests)));
    }

    private void verifyMultiRangeGets(int expected, String path) {
        wm.verify(expected, getRequestedFor(urlEqualTo(path)).withHeader("Range", matching(MULTI_RANGE)));
    }

    /** The answer of a server ignoring the Range header. */
    private static ResponseDefinitionBuilder wholeObject() {
        return aResponse()
                .withStatus(200)
                .withHeader("Content-Type", "application/octet-stream")
                .withBody(slice(0, 1_000));
    }

    private static ResponseDefinitionBuilder singleRange(long offset, int length) {
        return singleRange(offset, length, FILE_SIZE);
    }

    private static ResponseDefinitionBuilder singleRange(long offset, int length, int objectSize) {
        long last = offset + length - 1;
        return aResponse()
                .withStatus(206)
                .withHeader("Content-Type", "application/octet-stream")
                .withHeader("Content-Range", "bytes " + offset + "-" + last + "/" + objectSize)
                .withBody(slice(offset, length));
    }

    private void stubEachRangeOfTheTwoGroups() {
        for (long[] range : TWO_GROUPS) {
            stubSingleRangeGet(range[0], (int) range[1]);
        }
    }

    private void stubSingleRangeGets() {
        stubSingleRangeGets(TEST_PATH);
    }

    private void stubSingleRangeGets(String path) {
        stubSingleRangeGet(path, 0, 100);
        stubSingleRangeGet(path, 600_000, 200);
    }

    private void stubSingleRangeGet(long offset, int length) {
        stubSingleRangeGet(TEST_PATH, offset, length);
    }

    /** Stubs one GET per piece of a range cut in {@code count} parts. Their lengths differ by one byte at most. */
    private void stubPieces(long offset, int length, int count) {
        for (int i = 0; i < count; i++) {
            int start = i * length / count;
            int end = (i + 1) * length / count;
            stubSingleRangeGet(offset + start, end - start);
        }
    }

    private void stubSingleRangeGet(String path, long offset, int length) {
        long last = offset + length - 1;
        stubRangeGet(path, "bytes=" + offset + "-" + last, singleRange(offset, length));
    }

    private void stubRangeGet(String path, String rangeHeader, ResponseDefinitionBuilder answer) {
        wm.stubFor(rangeGet(path, rangeHeader, answer));
    }

    private static MappingBuilder rangeGet(String path, String rangeHeader, ResponseDefinitionBuilder answer) {
        return get(urlEqualTo(path)).withHeader("Range", equalTo(rangeHeader)).willReturn(answer);
    }

    private void stubUnsatisfiableSingleRangeGet(long offset, int length) {
        long last = offset + length - 1;
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo("bytes=" + offset + "-" + last))
                .willReturn(aResponse().withStatus(416).withHeader("Content-Range", "bytes */" + FILE_SIZE)));
    }

    /**
     * Each row names an answer to the GET of the ranges {@code 0-99} and {@code 600000-600199} leaving at least one of
     * them to a GET of its own.
     */
    static Stream<Arguments> answersLeavingRangesOut() throws IOException {
        return Stream.of(
                Arguments.argumentSet("200", aResponse().withStatus(200).withBody(slice(0, 1000))),
                Arguments.argumentSet("400", aResponse().withStatus(400)),
                Arguments.argumentSet(
                        "416", aResponse().withStatus(416).withHeader("Content-Range", "bytes */" + FILE_SIZE)),
                Arguments.argumentSet(
                        "a single range",
                        aResponse()
                                .withStatus(206)
                                .withHeader("Content-Range", "bytes 0-99/" + FILE_SIZE)
                                .withBody(slice(0, 100))),
                Arguments.argumentSet("one part of two", multipartResponse(multipartBody(new long[][] {{0, 100}}))));
    }

    @ParameterizedTest
    @MethodSource("answersLeavingRangesOut")
    void batchFreesItsPermitFirst(ResponseDefinitionBuilder answer) {
        stubSingleRangeGets();
        stubTheTwoRanges(answer);
        HttpOrigin origin = originWithOnePermit();
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        try (HttpRangeReader limited = readerUnder(origin)) {
            assertContents(requests, counts(limited.readRanges(requests)));
        }

        assertThat(origin.limit().available()).isEqualTo(1);
    }

    /** Each row names an answer to the GET of the ranges {@code 0-99} and {@code 600000-600199} failing the batch. */
    static Stream<Arguments> answersFailingTheBatch() throws IOException {
        byte[] truncated = Arrays.copyOf(multipartBody(new long[][] {{0, 100}, {600_000, 200}}), 150);
        byte[] withoutContentRange = ("--" + BOUNDARY + "\r\n\r\n").getBytes(StandardCharsets.ISO_8859_1);
        return Stream.of(
                Arguments.argumentSet("500", aResponse().withStatus(500)),
                Arguments.argumentSet("a truncated body", multipartResponse(truncated)),
                Arguments.argumentSet("a part without Content-Range", multipartResponse(withoutContentRange)));
    }

    @ParameterizedTest
    @MethodSource("answersFailingTheBatch")
    void failedBatchGivesThePermitBack(ResponseDefinitionBuilder answer) {
        stubTheTwoRanges(answer);
        HttpOrigin origin = originWithOnePermit();
        List<RangeRequest> requests = batchOf(new long[][] {{0, 100}, {600_000, 200}});

        try (HttpRangeReader limited = readerUnder(origin)) {
            assertThatThrownBy(() -> limited.readRanges(requests)).isInstanceOf(StorageException.class);
        }

        assertThat(origin.limit().available()).isEqualTo(1);
    }

    private void stubTheTwoRanges(ResponseDefinitionBuilder answer) {
        stubTheTwoRanges(TEST_PATH, answer);
    }

    private void stubTheTwoRanges(String path, ResponseDefinitionBuilder answer) {
        stubRangeGet(path, "bytes=0-99,600000-600199", answer);
    }

    /** The server of a test, with one request in flight. A read left waiting for the permit fails after 5 seconds. */
    private static HttpOrigin originWithOnePermit() {
        return originWithOnePermit(System::nanoTime);
    }

    private static HttpOrigin originWithOnePermit(LongSupplier clock) {
        return new HttpOrigin("http://localhost", new HttpClientSettings(1, Duration.ofSeconds(5)), clock);
    }

    private HttpRangeReader readerUnder(HttpOrigin origin) {
        return readerUnder(origin, BatchSettings.httpDefaults());
    }

    private HttpRangeReader readerUnder(HttpOrigin origin, BatchSettings settings) {
        HttpClient client = HttpClient.newHttpClient();
        return new HttpRangeReader(uriOf(TEST_PATH), client, HttpAuthentication.NONE, settings, origin);
    }

    private HttpRangeReader readerWith(BatchSettings settings) {
        HttpClient client = HttpClient.newHttpClient();
        return new HttpRangeReader(uriOf(TEST_PATH), client, HttpAuthentication.NONE, settings);
    }

    /**
     * Stubs one multi-range GET naming {@code ranges} in order, answered with {@code parts}, and returns its Range
     * header.
     */
    private String stubMultiRangeGet(long[][] ranges, long[][] parts) throws IOException {
        StringBuilder rangeHeader = new StringBuilder("bytes=");
        for (int i = 0; i < ranges.length; i++) {
            if (i > 0) {
                rangeHeader.append(',');
            }
            rangeHeader.append(ranges[i][0]).append('-').append(ranges[i][0] + ranges[i][1] - 1);
        }
        String header = rangeHeader.toString();
        wm.stubFor(get(urlEqualTo(TEST_PATH))
                .withHeader("Range", equalTo(header))
                .willReturn(multipartResponse(multipartBody(parts))));
        return header;
    }

    /**
     * Holds the responses of the stubs naming it until a stub with the {@value #RELEASE} parameter is matched, or until
     * the test releases them. A test picks this way the last one answered of two concurrent requests.
     */
    private static final class HoldUntilReleased implements ResponseDefinitionTransformerV2 {
        static final String NAME = "hold-until-released";
        static final String RELEASE = "release";

        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public String getName() {
            return NAME;
        }

        @Override
        public boolean applyGlobally() {
            return false;
        }

        @Override
        public ResponseDefinition transform(ServeEvent serveEvent) {
            boolean release = serveEvent.getTransformerParameters().getBoolean(RELEASE, false);
            if (release) {
                release();
            } else {
                awaitRelease();
            }
            return serveEvent.getResponseDefinition();
        }

        void release() {
            released.countDown();
        }

        private void awaitRelease() {
            try {
                if (!released.await(10, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("no releasing request arrived");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted while holding a response", e);
            }
        }
    }
}
