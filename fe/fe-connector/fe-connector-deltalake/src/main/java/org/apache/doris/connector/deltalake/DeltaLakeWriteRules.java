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

package org.apache.doris.connector.deltalake;

import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorStatementScopes;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.write.ConnectorWriteRules;

import io.delta.kernel.Snapshot;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Per-statement rules. A cached table schema is not proof that the required write projections were bound. */
final class DeltaLakeWriteRules {
    static final String GENERATION = "delta.generationExpression";
    static final String NAMESPACE = "deltalake.write-rules";

    private DeltaLakeWriteRules() {
    }

    static boolean required(Snapshot snapshot) {
        return snapshot.getSchema().fields().stream().anyMatch(field -> field.getMetadata().contains(GENERATION));
    }

    static Optional<ConnectorWriteRules> resolve(ConnectorSession session, DeltaLakeTableHandle table,
            Snapshot snapshot) {
        if (!required(snapshot)) {
            return Optional.empty();
        }
        return Optional.of(ConnectorStatementScopes.resolveInStatement(session, NAMESPACE, table.getDatabase(),
                key(table, snapshot), () -> build(snapshot)));
    }

    private static String key(DeltaLakeTableHandle table, Snapshot snapshot) {
        return table.getTable() + ":" + table.getTableId() + ":" + snapshot.getVersion();
    }

    private static ConnectorWriteRules build(Snapshot snapshot) {
        Map<String, String> generated = new LinkedHashMap<>();
        for (StructField field : snapshot.getSchema().fields()) {
            if (field.getMetadata().contains(GENERATION)) {
                generated.put(field.getName(), field.getMetadata().getString(GENERATION));
            }
        }
        Set<String> emptyAsNull = new HashSet<>();
        for (StructField field : DeltaLakePartitionValues.fields(snapshot)) {
            if (field.getDataType() instanceof StringType || field.getDataType() instanceof BinaryType) {
                emptyAsNull.add(field.getName());
            }
        }
        return new ConnectorWriteRules(generated, Map.of(), emptyAsNull);
    }

    static void requireBound(ConnectorSession session, DeltaLakeTableHandle table, Snapshot snapshot) {
        if (required(snapshot)) {
            ConnectorWriteRules rules = ConnectorStatementScopes.getIfPresent(session, NAMESPACE,
                    table.getDatabase(), key(table, snapshot));
            if (rules == null || !rules.isBound()) {
                throw new DorisConnectorException("Delta Lake generatedColumns require bound write expressions for "
                        + table.getTable());
            }
        }
    }
}
