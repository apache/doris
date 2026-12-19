// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.doris.connector.cache;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;

/**
 * Declarative definition of one physical metadata cache in a catalog.
 *
 * <p>The scope resolver is mandatory. It is the only invalidation dependency a framework-owned cache declares:
 * every value published by the cache is registered at that scope, so catalog/database/table/partition invalidation
 * automatically covers it without a connector-maintained list of sibling caches.
 */
public final class MetaCacheDefinition<K, V> {
    private final String name;
    private final String budgetGroup;
    private final CacheSpec cacheSpec;
    private final Function<K, ScopePath> scopeResolver;
    private final Function<K, V> loader;
    private final MetaCacheRemovalListener<K, V> removalListener;
    private final BiConsumer<K, V> discardListener;
    private final Duration refreshAfterWrite;
    private final Executor refreshExecutor;
    private final boolean autoRefresh;
    private final boolean expireAtRefreshInterval;
    private final MetaCacheSizeEstimator<K, V> sizeEstimator;
    private final Predicate<V> retentionPredicate;
    private final ToLongFunction<V> accessTtlSeconds;

    private MetaCacheDefinition(Builder<K, V> builder) {
        name = requireName(builder.name);
        budgetGroup = requireName(builder.budgetGroup == null ? builder.name : builder.budgetGroup);
        cacheSpec = Objects.requireNonNull(builder.cacheSpec, "cacheSpec can not be null");
        scopeResolver = Objects.requireNonNull(builder.scopeResolver, "scopeResolver can not be null");
        loader = builder.loader;
        removalListener = builder.removalListener;
        discardListener = builder.discardListener;
        refreshAfterWrite = builder.refreshAfterWrite;
        refreshExecutor = builder.refreshExecutor;
        autoRefresh = builder.autoRefresh;
        expireAtRefreshInterval = builder.expireAtRefreshInterval;
        sizeEstimator = builder.sizeEstimator;
        retentionPredicate = builder.retentionPredicate;
        accessTtlSeconds = builder.accessTtlSeconds;
        if ((refreshAfterWrite != null || autoRefresh) && loader == null) {
            throw new IllegalArgumentException("refresh-after-write requires a default loader");
        }
        if (refreshAfterWrite != null && autoRefresh) {
            throw new IllegalArgumentException("a fixed refresh-after-write excludes the automatic one");
        }
        if (expireAtRefreshInterval && (autoRefresh || refreshAfterWrite != null || accessTtlSeconds != null)) {
            throw new IllegalArgumentException("expiring at the refresh interval excludes refresh and per-value TTLs");
        }
    }

    public static <K, V> Builder<K, V> builder(
            String name, CacheSpec cacheSpec, Function<K, ScopePath> scopeResolver) {
        return new Builder<>(name, cacheSpec, scopeResolver);
    }

    public String name() {
        return name;
    }

    String budgetGroup() {
        return budgetGroup;
    }

    CacheSpec cacheSpec() {
        return cacheSpec;
    }

    ScopePath scope(K key) {
        return Objects.requireNonNull(
                scopeResolver.apply(Objects.requireNonNull(key, "key can not be null")),
                "scopeResolver can not return null");
    }

    Function<K, V> loader() {
        return loader;
    }

    MetaCacheRemovalListener<K, V> removalListener() {
        return removalListener;
    }

    BiConsumer<K, V> discardListener() {
        return discardListener;
    }

    Duration refreshAfterWrite() {
        return refreshAfterWrite;
    }

    Executor refreshExecutor() {
        return refreshExecutor;
    }

    boolean autoRefresh() {
        return autoRefresh;
    }

    boolean expireAtRefreshInterval() {
        return expireAtRefreshInterval;
    }

    MetaCacheSizeEstimator<K, V> sizeEstimator() {
        return sizeEstimator;
    }

    ToLongFunction<V> accessTtlSeconds() {
        return accessTtlSeconds;
    }

    Predicate<V> retentionPredicate() {
        return retentionPredicate;
    }

    private static String requireName(String name) {
        String nonNullName = Objects.requireNonNull(name, "name can not be null");
        if (nonNullName.isEmpty()) {
            throw new IllegalArgumentException("name can not be empty");
        }
        return nonNullName;
    }

    public static final class Builder<K, V> {
        private final String name;
        private final CacheSpec cacheSpec;
        private final Function<K, ScopePath> scopeResolver;
        private Function<K, V> loader;
        private MetaCacheRemovalListener<K, V> removalListener;
        private BiConsumer<K, V> discardListener;
        private Duration refreshAfterWrite;
        private Executor refreshExecutor;
        private boolean autoRefresh;
        private boolean expireAtRefreshInterval;
        private MetaCacheSizeEstimator<K, V> sizeEstimator;
        private Predicate<V> retentionPredicate = value -> true;
        private ToLongFunction<V> accessTtlSeconds;
        private String budgetGroup;

        private Builder(String name, CacheSpec cacheSpec, Function<K, ScopePath> scopeResolver) {
            this.name = name;
            this.cacheSpec = cacheSpec;
            this.scopeResolver = scopeResolver;
        }

        /**
         * The catalog-level loader: {@link MetaCache#get(Object)} misses and every background refresh run it. A
         * refresh never runs the loader a caller passed to {@link MetaCache#get(Object, Function)}, because that
         * one may hold the caller's request state; so this loader needs nothing but the key.
         */
        public Builder<K, V> loader(Function<K, V> loader) {
            this.loader = Objects.requireNonNull(loader, "loader can not be null");
            return this;
        }

        public Builder<K, V> removalListener(MetaCacheRemovalListener<K, V> removalListener) {
            this.removalListener = Objects.requireNonNull(removalListener, "removalListener can not be null");
            return this;
        }

        /**
         * Registers cleanup for a loaded value that never becomes cache-owned, for example because caching is
         * disabled or invalidation rejects publication. The caller still owns and may return the value.
         */
        public Builder<K, V> discardListener(BiConsumer<K, V> discardListener) {
            this.discardListener = Objects.requireNonNull(discardListener, "discardListener can not be null");
            return this;
        }

        public Builder<K, V> refreshAfterWrite(Duration duration, Executor executor) {
            Duration nonNullDuration = Objects.requireNonNull(duration, "duration can not be null");
            if (nonNullDuration.isZero() || nonNullDuration.isNegative()) {
                throw new IllegalArgumentException("refresh-after-write duration must be positive");
            }
            this.refreshAfterWrite = nonNullDuration;
            this.refreshExecutor = Objects.requireNonNull(executor, "refreshExecutor can not be null");
            return this;
        }

        /**
         * Refreshes with FE's interval and executor ({@link MetaCacheGovernance#configureAutoRefresh}): a value
         * that is read again once it is older than the interval is reloaded in the background with the default
         * {@link #loader}, and the read returns the current value meanwhile. A value whose TTL is "no
         * expiration" ({@link CacheSpec#CACHE_NO_TTL}, or a negative {@link #accessTtlSeconds}) is never
         * refreshed; it changes only when it is invalidated.
         */
        public Builder<K, V> autoRefresh() {
            this.autoRefresh = true;
            return this;
        }

        /**
         * For a cache that only its readers can fill (streaming or bulk loads, no default {@link #loader}): a value
         * expires once it is older than FE's refresh interval ({@link MetaCacheGovernance#configureAutoRefresh}),
         * so the next reader loads it again through its own path. A TTL of "no expiration"
         * ({@link CacheSpec#CACHE_NO_TTL}) sets no such limit.
         */
        public Builder<K, V> expireAtRefreshInterval() {
            this.expireAtRefreshInterval = true;
            return this;
        }

        public Builder<K, V> sizeEstimator(MetaCacheSizeEstimator<K, V> estimator) {
            this.sizeEstimator = Objects.requireNonNull(estimator, "estimator can not be null");
            return this;
        }

        /**
         * Declines retention of request-owned values, independently of count or weight limits. The predicate
         * must be pure and non-blocking; a declined load is still returned and its discard listener runs.
         * Use load scopes as well when an in-flight value must not be shared between requests.
         */
        public Builder<K, V> retainIf(Predicate<V> predicate) {
            this.retentionPredicate = Objects.requireNonNull(predicate, "retention predicate can not be null");
            return this;
        }

        /**
         * For a heterogeneous cache whose access TTL is known only when loading the value.
         * The function must be pure and non-blocking. Return a negative value for no expiry.
         * Use retainIf to decline publication altogether.
         */
        public Builder<K, V> accessTtlSeconds(ToLongFunction<V> ttl) {
            this.accessTtlSeconds = Objects.requireNonNull(ttl, "access TTL function");
            return this;
        }

        /** Shares one configured weight limit across physical caches in the same logical entry group. */
        public Builder<K, V> budgetGroup(String budgetGroup) {
            this.budgetGroup = requireName(budgetGroup);
            return this;
        }

        public MetaCacheDefinition<K, V> build() {
            return new MetaCacheDefinition<>(this);
        }
    }
}
