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

package org.apache.doris.datasource.iceberg;

import com.google.common.base.Preconditions;
import com.google.common.collect.MapMaker;
import org.apache.iceberg.io.FileIO;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;

/** Keeps catalog-owned IO discoverable independently of evictable table and snapshot entries. */
final class IcebergFileIOTracker {
    // Values must not retain either weak key: retired catalog generations and their IO remain collectible.
    private final ConcurrentMap<IcebergMetadataOps, TrackedFileIos> generations =
            new MapMaker().weakKeys().makeMap();

    void track(long catalogId, IcebergMetadataOps generation, FileIO fileIO) {
        if (fileIO == null) {
            return;
        }
        TrackedFileIos tracked = generations.computeIfAbsent(generation, ignored -> new TrackedFileIos(catalogId));
        Preconditions.checkState(tracked.catalogId == catalogId,
                "An Iceberg metadata generation cannot belong to different catalogs");
        tracked.fileIos.put(fileIO, Boolean.TRUE);
    }

    List<FileIO> snapshot(long catalogId) {
        IdentityHashMap<FileIO, Boolean> seen = new IdentityHashMap<>();
        List<FileIO> result = new ArrayList<>();
        for (Map.Entry<IcebergMetadataOps, TrackedFileIos> generation : generations.entrySet()) {
            TrackedFileIos tracked = generation.getValue();
            if (tracked.catalogId == catalogId) {
                for (FileIO fileIO : tracked.fileIos.keySet()) {
                    if (seen.put(fileIO, Boolean.TRUE) == null) {
                        result.add(fileIO);
                    }
                }
            }
        }
        // Keep the weak registrations: a retained writer may refill its cache after this refresh's snapshot.
        return result;
    }

    private static final class TrackedFileIos {
        private final long catalogId;
        private final ConcurrentMap<FileIO, Boolean> fileIos = new MapMaker().weakKeys().makeMap();

        private TrackedFileIos(long catalogId) {
            this.catalogId = catalogId;
        }
    }
}
