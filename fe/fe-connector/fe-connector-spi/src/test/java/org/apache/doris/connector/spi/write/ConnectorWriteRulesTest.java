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

package org.apache.doris.connector.spi.write;

import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

class ConnectorWriteRulesTest {
    @Test
    void freezesRuleInputsWithoutSharingBindingAcrossStatements() {
        var projections = new LinkedHashMap<>(Map.of("x", "coalesce(x, 0)"));
        var generated = new LinkedHashMap<>(Map.of("g", "x"));
        var assertion = new ConnectorWriteAssertion("g > 0", "expected positive g");
        var checks = new ArrayList<>(List.of(assertion));
        var create = ConnectorCreateTableRequest.builder().dbName("db").tableName("t")
                .generatedColumns(generated).build();
        var first = new ConnectorWriteRules(projections, generated, checks);
        var second = new ConnectorWriteRules(projections, generated, checks);
        projections.clear();
        generated.clear();
        checks.clear();
        Assertions.assertEquals("coalesce(x, 0)", first.getInputProjections().get("x"));
        Assertions.assertEquals(Map.of("g", "x"), create.getGeneratedColumns());
        Assertions.assertEquals(create.getGeneratedColumns(), first.getGeneratedColumns());
        Assertions.assertEquals(Set.of("g"), first.getGeneratedColumnNames());
        Assertions.assertEquals(List.of(assertion), first.getAssertions());
        Assertions.assertEquals("expected positive g", assertion.message());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> first.getInputProjections().clear());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> first.getGeneratedColumns().clear());
        Assertions.assertThrows(UnsupportedOperationException.class, () -> first.getAssertions().clear());
        first.markBound();
        Assertions.assertTrue(first.isBound());
        Assertions.assertFalse(second.isBound());
    }
}
