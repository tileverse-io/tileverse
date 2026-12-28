/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.http;

import io.tileverse.storage.http.RequestLimit.Permit;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Optional;
import javax.net.ssl.SSLSession;
import org.jspecify.annotations.NullMarked;

/**
 * The answer to a request sent under a {@link RequestLimit}. Its body releases the permit of the request at its end or
 * when it is closed, and tells the limit about the bytes received.
 *
 * <p>The body is wrapped here and not in a {@code BodyHandler}, because an {@code HttpClient} passed by the caller may
 * ignore the handler.
 */
@NullMarked
final class PermittedResponse implements HttpResponse<InputStream> {

    private final HttpResponse<InputStream> answer;
    private final InputStream body;

    PermittedResponse(HttpResponse<InputStream> answer, RequestLimit limit, Permit permit) {
        this.answer = answer;
        this.body = new PermittedBody(answer.body(), limit, permit);
    }

    @Override
    public InputStream body() {
        return body;
    }

    @Override
    public int statusCode() {
        return answer.statusCode();
    }

    @Override
    public HttpHeaders headers() {
        return answer.headers();
    }

    @Override
    public HttpRequest request() {
        return answer.request();
    }

    @Override
    public Optional<HttpResponse<InputStream>> previousResponse() {
        return answer.previousResponse();
    }

    @Override
    public Optional<SSLSession> sslSession() {
        return answer.sslSession();
    }

    @Override
    public URI uri() {
        return answer.uri();
    }

    @Override
    public HttpClient.Version version() {
        return answer.version();
    }

    private static final class PermittedBody extends InputStream {

        private final InputStream body;
        private final RequestLimit limit;
        private final Permit permit;

        PermittedBody(InputStream body, RequestLimit limit, Permit permit) {
            this.body = body;
            this.limit = limit;
            this.permit = permit;
        }

        @Override
        public int read() throws IOException {
            int value = body.read();
            if (value == -1) {
                permit.release();
            } else {
                limit.byteReceived();
            }
            return value;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            int count = body.read(buffer, offset, length);
            if (count == -1) {
                permit.release();
            } else if (count > 0) {
                limit.byteReceived();
            }
            return count;
        }

        @Override
        public int available() throws IOException {
            return body.available();
        }

        @Override
        public void close() throws IOException {
            try {
                body.close();
            } finally {
                permit.release();
            }
        }
    }
}
