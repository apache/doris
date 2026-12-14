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

package org.apache.doris.connector.spi.index;

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;

import java.util.List;

/**
 * Listing the indexes of a catalog's tables for {@code SHOW INDEX | INDEXES | KEY | KEYS FROM <table>}.
 *
 * <p><b>Optional: implement this interface on the catalog's metadata, or do not.</b> Implementing it is the
 * declaration; there is no capability flag. For a table of a catalog whose metadata implements it, the engine checks
 * the user's SHOW privilege on the table, resolves the table and shows one row per (index, column) of what
 * {@link #listIndexes} returns, in both of its output layouts. For a catalog whose metadata does not implement it,
 * {@code SHOW INDEX} returns what it always has, without looking the table up.</p>
 */
public interface ConnectorIndexOps {

    /**
     * The indexes of {@code table}, in the order to show them. The connector decides which version of the table it
     * reads, typically the latest. Called on the FE that received the statement.
     *
     * @throws org.apache.doris.connector.spi.DorisConnectorException with a message for the user when the table
     *         cannot list its indexes, such as a table of a kind the connector does not inspect, or when reading
     *         them fails
     */
    List<ConnectorIndex> listIndexes(ConnectorSession session, ConnectorTableHandle table);
}
