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

package org.apache.doris.connector.lance;

import java.util.Objects;

/** One physical index entry (segment) of a dataset, a row of {@code lance_index_entries()}. */
final class LancePhysicalIndexEntry {
    private final String name;
    private final String uuid;
    private final long datasetVersion;

    LancePhysicalIndexEntry(String name, String uuid, long datasetVersion) {
        this.name = Objects.requireNonNull(name, "name");
        this.uuid = Objects.requireNonNull(uuid, "uuid");
        this.datasetVersion = datasetVersion;
    }

    /** The logical index the entry belongs to. */
    String getName() {
        return name;
    }

    String getUuid() {
        return uuid;
    }

    /** The dataset version the entry was built at. */
    long getDatasetVersion() {
        return datasetVersion;
    }

    @Override
    public String toString() {
        return "LancePhysicalIndexEntry{name=" + name + ", uuid=" + uuid + ", datasetVersion=" + datasetVersion + "}";
    }
}
