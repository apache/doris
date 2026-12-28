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

package org.apache.doris.connector.spi.handle;

import java.io.Serializable;
import java.util.List;
import java.util.Set;

/**
 * Opaque column handle. Implementations must correctly implement
 * {@link #hashCode()} and {@link #equals(Object)}.
 */
public interface ConnectorColumnHandle extends Serializable {

    /**
     * Returns a handle scoped to the stable field IDs that the engine actually projected below this
     * top-level column. The engine also invokes this method with an empty set for a name-based nested
     * projection whose schema does not publish stable field IDs. Connectors that do not need nested
     * projection information keep the original opaque handle.
     */
    default ConnectorColumnHandle withProjectedFieldIds(Set<Integer> projectedFieldIds) {
        return this;
    }

    /**
     * Logical paths including the root name, for validation only. They include predicate
     * accesses and do not authorize the connector to narrow a physical projection.
     */
    default ConnectorColumnHandle withLogicalReadPaths(List<List<String>> paths) {
        return this;
    }

    @Override
    int hashCode();

    @Override
    boolean equals(Object other);
}
