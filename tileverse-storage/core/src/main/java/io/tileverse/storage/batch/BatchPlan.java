/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */
package io.tileverse.storage.batch;

import java.util.List;

/**
 * The fetches planned for a batch, with the piece length used to cut its large requests.
 *
 * @param fetches the fetches to read, in the order given by {@link BatchPlanner}; empty when no request needs any byte
 * @param pieceTarget the shortest length of a piece, in bytes. A request longer than the fetch cap is cut into as many
 *     pieces of this length as fit in it, and the pieces share the rest
 */
public record BatchPlan(List<PlannedFetch> fetches, long pieceTarget) {

    /** Defensively copies the fetches. */
    public BatchPlan {
        fetches = List.copyOf(fetches);
    }
}
