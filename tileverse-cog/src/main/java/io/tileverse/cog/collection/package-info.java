/*
 * Copyright (c) 2026 Multiversio LLC.
 *
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Collections of Cloud Optimized GeoTIFFs: the objects of a directory or a glob of a tileverse-storage container.
 *
 * <p>{@link io.tileverse.cog.collection.CogLocation#parse} tells whether a URL names one object or a
 * {@link io.tileverse.cog.collection.CogLocation.Collection collection}.
 * {@link io.tileverse.cog.collection.CogCollection#open} opens a collection, lists its items within a bound and finds
 * one by its id. A {@link io.tileverse.cog.collection.CogCollection.Item} opens as a
 * {@link io.tileverse.storage.RangeReader}, for {@link io.tileverse.cog.CogImage#open(io.tileverse.storage.RangeReader)
 * CogImage} to read.
 */
package io.tileverse.cog.collection;
