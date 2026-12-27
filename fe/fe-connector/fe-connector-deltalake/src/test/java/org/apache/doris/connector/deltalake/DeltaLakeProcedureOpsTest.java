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
import org.apache.doris.connector.spi.procedure.ProcedureExecutionMode;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

class DeltaLakeProcedureOpsTest extends DeltaLakeWriteTestBase {
    @Test
    void validatesRestoreArguments() {
        Assertions.assertEquals(0, DeltaLakeProcedureOps.restoreTarget(null, Map.of("VeRsIoN", "0")).coordinate());
        Assertions.assertEquals(1000, DeltaLakeProcedureOps.restoreTarget(
                null, Map.of("timestamp", "1970-01-01 00:00:01")).coordinate());
        for (Map<String, String> args : List.of(Map.<String, String>of(), Map.of("bad", "1"),
                Map.of("version", "1", "timestamp", "10"), Map.of("version", "1", "VERSION", "2"),
                Map.of("version", "-1"), Map.of("version", "1.0"), Map.of("version", "9223372036854775808"),
                Map.of("timestamp", "bad"))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeProcedureOps.restoreTarget(null, args), args.toString());
        }
    }

    @Test
    void normalizesSnakeAndKebabCaseArguments() {
        Set<String> allowed = Set.of("dry_run", "target_file_size_bytes");
        Assertions.assertEquals(
                Map.of("dry_run", "true", "target_file_size_bytes", "65536"),
                DeltaLakeProcedureOps.normalizeArguments("TEST",
                        Map.of("DRY-RUN", "true", "target-file-size-bytes", "65536"), allowed));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeProcedureOps.normalizeArguments("TEST",
                        Map.of("dry_run", "true", "dry-run", "false"), allowed))
                .getMessage().contains("Duplicate Delta TEST argument"));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> DeltaLakeProcedureOps.normalizeArguments("TEST",
                        Map.of("target-file_size-bytes", "65536"), allowed))
                .getMessage().contains("Unknown Delta TEST argument"));
    }

    @Test
    void dispatchAndScope() {
        DeltaLakeTableHandle table = new DeltaLakeTableHandle("db", "t", create());
        var ops = new DeltaLakeProcedureOps(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", location)), null);
        Assertions.assertEquals(ProcedureExecutionMode.SINGLE_CALL, ops.getExecutionMode("RESTORE"));
        for (String name : List.of("VaCuUm", "OPTIMIZE")) {
            Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.execute(null, table, name, Map.of(), null, List.of())).getMessage()
                    .contains("not implemented"));
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> ops.execute(null, table, name, Map.of("bad", "1"), null, List.of()));
        }
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.execute(null, table, "bad", Map.of(), null, List.of())).getMessage().contains("Unknown"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.execute(null, table, "restore", Map.of("version", "0"), null, List.of("p")));
        Assertions.assertThrows(DorisConnectorException.class, () -> ops.execute(null,
                table.asSystemTable(DeltaLakeTableKind.HISTORY), "restore", Map.of("version", "0"), null, List.of()));
    }

    @Test
    void gatesOnlyManagedMaintenanceAndRequiresMatchingProtocol() {
        for (boolean enabled : List.of(false, true)) {
            var uc = DeltaLakeCatalogProperties.of(Map.of("deltalake.catalog.type", "uc",
                    "deltalake.uc.uri", "https://example.org", "deltalake.uc.catalog", "main",
                    DeltaLakeCatalogProperties.MANAGED_MAINTENANCE, Boolean.toString(enabled)));
            DeltaLakeProcedureOps.checkMaintenance("restore", uc, true, true);
            for (String name : List.of("optimize", "vacuum")) {
                DeltaLakeProcedureOps.checkMaintenance(name, uc, false, false);
                if (enabled) {
                    DeltaLakeProcedureOps.checkMaintenance(name, uc, true, true);
                } else {
                    Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                            () -> DeltaLakeProcedureOps.checkMaintenance(name, uc, true, true))
                            .getMessage().contains(DeltaLakeCatalogProperties.MANAGED_MAINTENANCE));
                }
            }
            for (boolean managed : List.of(true, false)) {
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> DeltaLakeProcedureOps.checkMaintenance("restore", uc, managed, !managed));
            }
        }
    }
}
