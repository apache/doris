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

package org.apache.doris.connector.spi.scan;

import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.pushdown.ConnectorExpression;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Inputs available when the optimizer considers a Top-N rewrite, before split planning.
 * The handle includes the selected snapshot. Names include filter, order and output columns
 * from both phases. Connectors can check them without fetching column handles from a catalog.
 *
 * The filter contains only convertible predicates directly above this scan.
 *
 * <p>Final filters and partition pruning may still change the selected readers. A connector must
 * decline if it cannot guarantee row lookup across every possible split of this scan.</p>
 */
public record ConnectorTopNScan(ConnectorTableHandle tableHandle, List<String> projectedColumns,
        Optional<ConnectorExpression> filter) {
    public ConnectorTopNScan(ConnectorTableHandle tableHandle, List<String> projectedColumns) {
        this(tableHandle, projectedColumns, Optional.empty());
    }

    public ConnectorTopNScan {
        Objects.requireNonNull(tableHandle, "tableHandle");
        projectedColumns = List.copyOf(projectedColumns);
        Objects.requireNonNull(filter, "filter");
    }
}
