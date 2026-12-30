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

import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorColumnPath;

import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

class DeltaLakeColumnDependenciesTest {
    private static StructType table(String expression) {
        return new StructType().add("A.B", IntegerType.INTEGER).add("-year", IntegerType.INTEGER)
                .add("a", new StructType().add("b", IntegerType.INTEGER).add("c", IntegerType.INTEGER))
                .add("a`b", IntegerType.INTEGER).add("year", IntegerType.INTEGER)
                .add("g", IntegerType.INTEGER, true, FieldMetadata.builder()
                        .putString(DeltaLakeWriteRules.GENERATION, expression).build());
    }

    private static void blocked(StructType schema, String... path) {
        Assertions.assertThrows(DorisConnectorException.class, () ->
                DeltaLakeColumnDependencies.checkChange(schema, ConnectorColumnPath.of(List.of(path))));
    }

    @Test
    void preservesIdentifierBoundariesAndProtectsAncestors() {
        StructType dotted = table("CAST((`a.b` * 2) AS BIGINT) /* year */");
        blocked(dotted, "a.B");
        blocked(dotted, "G");
        DeltaLakeColumnDependencies.checkChange(dotted, ConnectorColumnPath.of(List.of("a", "b")));
        DeltaLakeColumnDependencies.checkChange(dotted, ConnectorColumnPath.of("year"));
        StructType nested = table("year(A.b)");
        blocked(nested, "a");
        blocked(nested, "A", "B");
        DeltaLakeColumnDependencies.checkChange(nested, ConnectorColumnPath.of("a.b"));
        DeltaLakeColumnDependencies.checkChange(nested, ConnectorColumnPath.of(List.of("a", "c")));
        blocked(table("`a``b`"), "A`B");
        blocked(table("a"), "a", "b");
        blocked(table("-year"), "year");
        var added = ConnectorColumnPath.of(List.of("a", "newField"));
        DeltaLakeColumnDependencies.checkParentShape(nested, added);
        Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeColumnDependencies.checkParentShape(table("a"), added));
    }

    @Test
    void ignoresLiteralsAndRejectsIncompleteDependencyAnalysis() {
        DeltaLakeColumnDependencies.checkChange(table("'year'"), ConnectorColumnPath.of("year"));
        blocked(table("`a.b` + unknown"), "year");
        blocked(table("`a.b` + "), "year");
    }
}
