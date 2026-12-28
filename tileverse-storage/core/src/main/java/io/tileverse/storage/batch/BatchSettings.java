/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import static java.util.Objects.requireNonNull;

import java.util.OptionalInt;

/**
 * The batch tuning of one {@code Storage}, resolved once when the Storage is created and handed to every reader it
 * opens: how far apart two ranges may be and still share a fetch, how large a merged fetch may grow, how many fetches
 * of one batch may be in flight at once, and how short a piece of a large request may be.
 *
 * <p>A merged fetch writes the bytes of each request straight into its target. Only a fetch of overlapping or repeated
 * requests borrows heap scratch for its whole extent: peak scratch memory of one batched read is at most the in-flight
 * bound times the fetch cap. If the bound is not set, it is 8, or up to 32 for a batch over HTTP/2 against a server
 * that refused a multi-range request.
 *
 * @param maxGapBytes largest gap between two ranges bridged by one fetch, in bytes; negative disables merging
 * @param maxFetchBytes upper bound on a single merged fetch, in bytes; positive
 * @param maxInFlightFetches how many fetches of one batch may run at once; zero removes the bound, and empty means that
 *     the user did not set it
 * @param minPieceBytes shortest piece cut out of a request longer than {@code maxFetchBytes}, in bytes; positive. It
 *     depends on the kind of backend, and is not a parameter of the Storage
 */
public record BatchSettings(int maxGapBytes, int maxFetchBytes, OptionalInt maxInFlightFetches, int minPieceBytes) {

    /** In-flight bound of a batch when the user did not set one. */
    public static final int DEFAULT_MAX_IN_FLIGHT_FETCHES = 8;

    /** Shortest piece of a large request read from an object store (8 MiB). */
    public static final int OBJECT_STORE_MIN_PIECE_BYTES = 8 * 1024 * 1024;

    /** Shortest piece of a large request read from a plain HTTP server (16 MiB). */
    public static final int HTTP_MIN_PIECE_BYTES = 16 * 1024 * 1024;

    /**
     * Validates the fetch cap, the in-flight bound and the piece length.
     *
     * @throws IllegalArgumentException if {@code maxFetchBytes} or {@code minPieceBytes} is not positive, or
     *     {@code maxInFlightFetches} is negative
     * @throws NullPointerException if {@code maxInFlightFetches} is null
     */
    public BatchSettings {
        if (maxFetchBytes <= 0) {
            throw new IllegalArgumentException("maxFetchBytes must be positive: " + maxFetchBytes);
        }
        requireNonNull(maxInFlightFetches, "maxInFlightFetches cannot be null");
        if (maxInFlightFetches.isPresent() && maxInFlightFetches.getAsInt() < 0) {
            throw new IllegalArgumentException(
                    "maxInFlightFetches cannot be negative: " + maxInFlightFetches.getAsInt());
        }
        if (minPieceBytes <= 0) {
            throw new IllegalArgumentException("minPieceBytes must be positive: " + minPieceBytes);
        }
    }

    /**
     * Creates settings with an in-flight bound set by the user, and the shortest piece of the object stores.
     *
     * @param maxGapBytes largest gap between two ranges bridged by one fetch, in bytes; negative disables merging
     * @param maxFetchBytes upper bound on a single merged fetch, in bytes; positive
     * @param maxInFlightFetches how many fetches of one batch may run at once; zero removes the bound
     * @throws IllegalArgumentException if {@code maxFetchBytes} is not positive or {@code maxInFlightFetches} is
     *     negative
     */
    public BatchSettings(int maxGapBytes, int maxFetchBytes, int maxInFlightFetches) {
        this(maxGapBytes, maxFetchBytes, OptionalInt.of(maxInFlightFetches), OBJECT_STORE_MIN_PIECE_BYTES);
    }

    /**
     * Combines a merge policy with an in-flight bound set by the user, and the shortest piece of the object stores.
     *
     * @param policy the merge policy
     * @param maxInFlightFetches how many fetches of one batch may run at once; zero removes the bound
     * @return the settings
     */
    public static BatchSettings of(CoalescingPolicy policy, int maxInFlightFetches) {
        requireNonNull(policy, "policy cannot be null");
        return new BatchSettings(policy.maxGapBytes(), policy.maxFetchBytes(), maxInFlightFetches);
    }

    /**
     * The default settings for object stores: {@link CoalescingPolicy#objectStoreDefaults()} and pieces of at least
     * {@link #OBJECT_STORE_MIN_PIECE_BYTES}, with the in-flight bound not set.
     *
     * @return the object-store defaults
     */
    public static BatchSettings objectStoreDefaults() {
        return withInFlightBoundNotSet(CoalescingPolicy.objectStoreDefaults(), OBJECT_STORE_MIN_PIECE_BYTES);
    }

    /**
     * The default settings for plain HTTP servers: {@link CoalescingPolicy#httpDefaults()} and pieces of at least
     * {@link #HTTP_MIN_PIECE_BYTES}, with the in-flight bound not set.
     *
     * @return the HTTP defaults
     */
    public static BatchSettings httpDefaults() {
        return withInFlightBoundNotSet(CoalescingPolicy.httpDefaults(), HTTP_MIN_PIECE_BYTES);
    }

    private static BatchSettings withInFlightBoundNotSet(CoalescingPolicy policy, int minPieceBytes) {
        return new BatchSettings(policy.maxGapBytes(), policy.maxFetchBytes(), OptionalInt.empty(), minPieceBytes);
    }

    /**
     * The merge policy these settings describe.
     *
     * @return the policy for {@link BatchPlanner}
     */
    public CoalescingPolicy coalescingPolicy() {
        return new CoalescingPolicy(maxGapBytes, maxFetchBytes);
    }

    /**
     * The in-flight bound as a concurrency cap for {@link BatchRunner}: {@value #DEFAULT_MAX_IN_FLIGHT_FETCHES} if it
     * is not set, and {@link Integer#MAX_VALUE} for zero, meaning no bound.
     *
     * @return the cap, at least 1
     */
    public int concurrencyCap() {
        int bound = maxInFlightFetches.orElse(DEFAULT_MAX_IN_FLIGHT_FETCHES);
        return bound == 0 ? Integer.MAX_VALUE : bound;
    }
}
