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

package org.apache.doris.connector.hive;

import org.apache.doris.connector.spi.ConnectorStatementScope;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * A memoizing {@link ConnectorStatementScope} for hive-connector unit tests. The hive connector module does not
 * depend on fe-core, so tests cannot use the engine's {@code ConnectorStatementScopeImpl}; this is a faithful
 * copy of it (mirrors the iceberg connector's test copy). Sharing one instance across a statement's forwards lets
 * a test prove that the heterogeneous gateway reuses ONE sibling metadata per owner per statement.
 */
final class TestStatementScope implements ConnectorStatementScope {

    private final ConcurrentHashMap<String, Object> cache = new ConcurrentHashMap<>();
    private final Set<String> planningKeys = ConcurrentHashMap.newKeySet();

    @Override
    @SuppressWarnings("unchecked")
    public <T> T computeIfAbsent(String key, Supplier<T> loader) {
        return (T) cache.computeIfAbsent(key, k -> loader.get());
    }

    @Override
    @SuppressWarnings("unchecked")
    public <T> T getIfPresent(String key) {
        return (T) cache.get(key);
    }

    @Override
    public <T> T computeIfAbsentForPlanning(String key, Supplier<T> loader) {
        T value = computeIfAbsent(key, loader);
        planningKeys.add(key);
        return value;
    }

    @Override
    public void endPlanning() {
        planningKeys.forEach(cache::remove);
        planningKeys.clear();
    }

    /** Whether something was memoized under {@code key}, e.g. the statement reuse map. */
    boolean contains(String key) {
        return cache.containsKey(key);
    }
}
