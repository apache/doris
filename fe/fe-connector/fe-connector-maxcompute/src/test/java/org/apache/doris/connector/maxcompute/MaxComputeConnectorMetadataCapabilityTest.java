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

package org.apache.doris.connector.maxcompute;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.ddl.ConnectorCreateTableRequest;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionField;
import org.apache.doris.connector.spi.ddl.ConnectorPartitionSpec;

import com.aliyun.odps.Odps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Collections;

/**
 * Pins the MaxCompute metadata capability declarations that change what the engine does.
 *
 * <p>A capability getter touches no instance field, so a {@code null} odps/helper keeps these tests
 * offline (same pattern as {@link MaxComputeBuildTableDescriptorTest}).</p>
 */
public class MaxComputeConnectorMetadataCapabilityTest {

    /**
     * F9 FIX-CAST-PUSHDOWN — pins that MaxCompute disables CAST-predicate pushdown.
     *
     * <p><b>WHY this matters:</b> the shared converter unwraps CAST shells, so if this returned
     * {@code true} (the SPI default), a predicate like {@code CAST(str_col AS INT)=5} would be pushed
     * to ODPS as {@code str_col="5"} and silently drop rows like {@code "05"}/{@code " 5"} at the
     * source (BE re-eval cannot recover source-dropped rows). Returning {@code false} makes
     * {@code PluginDrivenScanNode.buildRemainingFilter} keep CAST conjuncts BE-only, mirroring legacy
     * (which never pushed CAST predicates). MUTATION: flipping the override to {@code true} (or
     * removing it, reverting to the default {@code true}) makes this red. Offline: the getter touches
     * no instance field, so null odps/helper/session is fine.</p>
     */
    @Test
    public void maxComputeDisablesCastPredicatePushdown() {
        MaxComputeConnectorMetadata metadata = new MaxComputeConnectorMetadata(
                null, null, "proj", "ep", "quota", Collections.emptyMap(),
                null); // null: partition cache unused by this test

        Assertions.assertFalse(metadata.supportsCastPredicatePushdown(null),
                "MaxCompute must disable CAST-predicate pushdown (F9): the converter unwraps CAST "
                        + "shells, and pushing the stripped predicate to ODPS under-matches at the "
                        + "source and silently drops rows BE re-eval cannot recover");
    }

    @Test
    public void rejectsExplicitPartitionDefinitions() {
        McStructureHelper helper = new McStructureHelper.ProjectSchemaTableHelper("project") {
            @Override
            public boolean tableExist(Odps client, String database, String table) {
                return false;
            }
        };
        MaxComputeConnectorMetadata metadata = new MaxComputeConnectorMetadata(
                null, helper, "project", "endpoint", "quota", Collections.emptyMap(), null);
        for (ConnectorPartitionSpec.Style style : new ConnectorPartitionSpec.Style[] {
                ConnectorPartitionSpec.Style.LIST, ConnectorPartitionSpec.Style.RANGE}) {
            ConnectorPartitionSpec spec = new ConnectorPartitionSpec(style, Collections.singletonList(
                    new ConnectorPartitionField("id", "identity", Collections.emptyList())), true);
            ConnectorCreateTableRequest request = ConnectorCreateTableRequest.builder()
                    .dbName("db").tableName("t").partitionSpec(spec)
                    .columns(java.util.Arrays.asList(
                            new ConnectorColumn("v", ConnectorType.of("INT"), null, true, null),
                            new ConnectorColumn("id", ConnectorType.of("INT"), null, false, null)))
                    .build();
            DorisConnectorException failure = Assertions.assertThrows(DorisConnectorException.class,
                    () -> metadata.createTable(null, request));
            Assertions.assertTrue(failure.getMessage().contains("explicit partition definitions"));
        }
    }
}
