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

import org.apache.doris.connector.spi.ConnectorPartitionInfo;

import java.util.List;

/**
 * The partitions of a Hive table as the engine reads them, with the partition-name listing and the partition keys
 * they were parsed from. A cached view is served only to a reader that holds the same listing and keys, so it
 * follows the cached partition names and has no freshness of its own.
 */
final class HivePartitionView {
    private final List<String> partitionNames;
    private final List<String> partitionKeys;
    private final List<ConnectorPartitionInfo> partitions;

    HivePartitionView(List<String> partitionNames, List<String> partitionKeys,
            List<ConnectorPartitionInfo> partitions) {
        this.partitionNames = partitionNames;
        this.partitionKeys = partitionKeys;
        this.partitions = partitions;
    }

    /**
     * Whether this view was parsed from {@code names} with {@code keys}. The cached names are the same object until
     * they are reloaded, and a reload that lists the same partitions costs a comparison instead of a new parse.
     */
    boolean isBuiltFrom(List<String> names, List<String> keys) {
        return partitionNames.equals(names) && partitionKeys.equals(keys);
    }

    List<String> getPartitionNames() {
        return partitionNames;
    }

    List<String> getPartitionKeys() {
        return partitionKeys;
    }

    List<ConnectorPartitionInfo> getPartitions() {
        return partitions;
    }
}
