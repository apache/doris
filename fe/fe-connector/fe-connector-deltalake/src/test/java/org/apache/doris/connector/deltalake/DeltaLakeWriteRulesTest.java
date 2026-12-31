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
import org.apache.doris.connector.spi.write.ConnectorWriteAssertion;

import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

class DeltaLakeWriteRulesTest {
    @Test
    void normalizesOnlyPartitionsAndChecksTheGeneratedPostImage() {
        StructType schema = new StructType().add("input", StringType.STRING).add("bin", BinaryType.BINARY)
                .add("a.`p", StringType.STRING, true, generation("`input`"));
        var rules = DeltaLakeWriteRules.build(schema, List.of(schema.at(1), schema.at(2)), Map.of());
        Assertions.assertEquals(Map.of("a.`p", "`input`"), rules.getGeneratedColumns());
        Assertions.assertEquals(Map.of("bin", "IF(LENGTH(`bin`) = 0, NULL, `bin`)"), rules.getInputProjections());
        Assertions.assertEquals(List.of(new ConnectorWriteAssertion(
                "`a.``p` IS NULL OR LENGTH(`a.``p`) > 0", "Empty generated partition value: a.`p")),
                rules.getAssertions());
    }

    @Test
    void deleteOnlyPlanningCanInspectRolesOfUnsupportedExpressions() {
        StructType schema = new StructType().add("x", IntegerType.INTEGER)
                .add("bad", LongType.LONG, true, generation("CAST((x * 2) AS BIGINT)"))
                .add("good", IntegerType.INTEGER, true, generation("x"));
        var rules = DeltaLakeWriteRules.build(schema, List.of(), Map.of());
        Assertions.assertEquals(Set.of("good", "bad"), rules.getGeneratedColumnNames());
        var failure = Assertions.assertThrows(DorisConnectorException.class, rules::getGeneratedColumns);
        Assertions.assertTrue(failure.getMessage().contains("unsafe integer arithmetic"));
        Assertions.assertFalse(rules.isBound());
    }

    @Test
    void checksSeeGeneratedValuesAndUseTheSameLiteralInBothDialects() {
        StructType schema = new StructType().add("x", StringType.STRING)
                .add("g", StringType.STRING, true, generation("x"));
        var rules = DeltaLakeWriteRules.build(schema, List.of(), Map.of("delta.constraints.valid", "g = 'O\\'Brien'"));
        Assertions.assertEquals(List.of(new ConnectorWriteAssertion("g = 'O''Brien'",
                "Check constraint failed: valid")), rules.getAssertions());
    }

    @Test
    void unsupportedPredicatesRetainEveryGeneratedNameEvenWhenTheInvariantComesFirst() {
        for (String predicate : List.of("x LIKE 'a%'", "n IN (1, 2)", "CASE WHEN n > 0 THEN true END", "x > n")) {
            var invariant = FieldMetadata.builder().putString("delta.invariants",
                    "{\"expression\":{\"expression\":\"" + predicate + "\"}}").build();
            StructType plain = new StructType().add("x", StringType.STRING).add("n", new DecimalType(20, 1));
            var check = DeltaLakeWriteRules.build(plain, List.of(), Map.of("delta.constraints.test", predicate));
            Assertions.assertTrue(check.getGeneratedColumnNames().isEmpty());
            Assertions.assertThrows(DorisConnectorException.class, check::getGeneratedColumns);
            StructType schema = plain.add("holder", IntegerType.INTEGER, true, invariant)
                    .add("g", StringType.STRING, true, generation("x"))
                    .add("h", StringType.STRING, true, generation("x"));
            var rules = DeltaLakeWriteRules.build(schema, List.of(), Map.of());
            Assertions.assertEquals(Set.of("g", "h"), rules.getGeneratedColumnNames());
            var failure = Assertions.assertThrows(DorisConnectorException.class, rules::getGeneratedColumns);
            Assertions.assertTrue(failure.getMessage().contains("delta.invariants on column holder"));
            Assertions.assertFalse(rules.isBound());
        }
    }

    private static FieldMetadata generation(String sql) {
        return FieldMetadata.builder().putString(DeltaLakeWriteRules.GENERATION, sql).build();
    }
}
