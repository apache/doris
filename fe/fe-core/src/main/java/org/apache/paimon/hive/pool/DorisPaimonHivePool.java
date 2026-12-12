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

package org.apache.paimon.hive.pool;

import org.apache.paimon.hive.HiveCatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.shade.caffeine2.com.github.benmanes.caffeine.cache.Cache;

import org.apache.hadoop.hive.conf.HiveConf;

/** Retires the SDK pool belonging to one Doris HMS catalog runtime. */
public final class DorisPaimonHivePool implements AutoCloseable {
    private final CachedClientPool.Key key;

    public DorisPaimonHivePool(HiveConf conf, Options options) {
        // Use the SDK's key builder under the same HMS identity that will load tables.
        key = CachedClientPool.extractKey(options.get(HiveCatalogOptions.METASTORE_CLIENT_CLASS),
                options.get(HiveCatalogOptions.CLIENT_POOL_CACHE_KEYS), conf);
    }

    @Override
    public void close() {
        // Close before removing the entry so the SDK's asynchronous removal listener
        // cannot take the connections while Doris is still retiring this catalog.
        Cache<CachedClientPool.Key, HiveClientPool> cache = CachedClientPool.clientPoolCache();
        if (cache != null) {
            HiveClientPool pool = cache.getIfPresent(key);
            if (pool != null) {
                try {
                    pool.close();
                } finally {
                    cache.asMap().remove(key, pool);
                }
            }
        }
    }
}
