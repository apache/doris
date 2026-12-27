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
    void validatesVacuumArguments() {
        var defaults = DeltaLakeProcedureOps.vacuumRequest(Map.of());
        Assertions.assertNull(defaults.retainHours());
        Assertions.assertFalse(defaults.dryRun());
        Assertions.assertEquals(DeltaLakeProcedureOps.VacuumMode.FULL, defaults.mode());
        Assertions.assertTrue(defaults.retentionCheckEnabled());

        var custom = DeltaLakeProcedureOps.vacuumRequest(Map.of(
                "ReTaIn_HoUrS", "0.5", "DrY_RuN", "TrUe", "MoDe", "lItE", "ReTeNtIoN_ChEcK_EnAbLeD", "FaLsE"));
        Assertions.assertEquals(0.5, custom.retainHours());
        Assertions.assertTrue(custom.dryRun());
        Assertions.assertEquals(DeltaLakeProcedureOps.VacuumMode.LITE, custom.mode());
        Assertions.assertFalse(custom.retentionCheckEnabled());

        var kebab = DeltaLakeProcedureOps.vacuumRequest(Map.of(
                "retain-hours", "24", "DRY-RUN", "true", "retention-check-enabled", "false"));
        Assertions.assertEquals(24.0, kebab.retainHours());
        Assertions.assertTrue(kebab.dryRun());
        Assertions.assertFalse(kebab.retentionCheckEnabled());

        for (Map<String, String> bad : List.of(
                Map.of("bad", "1"),
                Map.of("retain_hours", "1", "RETAIN_HOURS", "2"),
                Map.of("dry_run", "true", "dry-run", "true"),
                Map.of("retain-hours", "1", "retain_hours", "1"),
                Map.of("retention-check_enabled", "false"),
                Map.of("retain_hours", ""),
                Map.of("retain_hours", "-0.1"),
                Map.of("retain_hours", "NaN"),
                Map.of("retain_hours", "Infinity"),
                Map.of("retain_hours", "abc"),
                Map.of("dry_run", "1"),
                Map.of("retention_check_enabled", "yes"),
                Map.of("mode", "fast"))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaLakeProcedureOps.vacuumRequest(bad), bad.toString());
        }
    }

    @Test
    void validatesOptimizeArguments() {
        var defaults = DeltaOptimizePlanner.parseRequest(Map.of());
        Assertions.assertNull(defaults.targetFileSizeBytes());
        Assertions.assertNull(defaults.minFileSizeBytes());
        Assertions.assertEquals(0.05, defaults.maxDeletedRowsRatio());
        Assertions.assertFalse(defaults.dryRun());
        Assertions.assertTrue(defaults.zorderColumns().isEmpty());
        Assertions.assertFalse(defaults.full());
        Assertions.assertNull(defaults.minCubeSizeBytes());

        var custom = DeltaOptimizePlanner.parseRequest(Map.of(
                "TaRgEt_FiLe_SiZe_ByTeS", "67108864",
                "MiN_FiLe_SiZe_ByTeS", "33554432",
                "MaX_DeLeTeD_RoWs_RaTiO", "0.1",
                "DrY_RuN", "TrUe",
                "ZoRdEr_By", " col_a , col_b ",
                "FuLl", "TrUe",
                "MiN_CuBe_SiZe_ByTeS", "16777216"));
        Assertions.assertEquals(67108864L, custom.targetFileSizeBytes());
        Assertions.assertEquals(33554432L, custom.minFileSizeBytes());
        Assertions.assertEquals(0.1, custom.maxDeletedRowsRatio());
        Assertions.assertTrue(custom.dryRun());
        Assertions.assertEquals(List.of("col_a", "col_b"), custom.zorderColumns());
        Assertions.assertTrue(custom.full());
        Assertions.assertEquals(16777216L, custom.minCubeSizeBytes());

        var kebab = DeltaOptimizePlanner.parseRequest(Map.of(
                "target-file-size-bytes", "67108864",
                "min-file-size-bytes", "33554432",
                "max-deleted-rows-ratio", "0.25",
                "DRY-RUN", "true",
                "zorder-by", "col_a, col_b",
                "min-cube-size-bytes", "16777216"));
        Assertions.assertEquals(67108864L, kebab.targetFileSizeBytes());
        Assertions.assertEquals(33554432L, kebab.minFileSizeBytes());
        Assertions.assertEquals(0.25, kebab.maxDeletedRowsRatio());
        Assertions.assertTrue(kebab.dryRun());
        Assertions.assertEquals(List.of("col_a", "col_b"), kebab.zorderColumns());
        Assertions.assertEquals(16777216L, kebab.minCubeSizeBytes());

        for (Map<String, String> bad : List.of(
                Map.of("bad", "1"),
                Map.of("dry-run", "true", "dry_run", "true"),
                Map.of("target-file-size-bytes", "100", "target_file_size_bytes", "100"),
                Map.of("target-file_size-bytes", "100"),
                Map.of("target_file_size_bytes", "0"),
                Map.of("target_file_size_bytes", "-1"),
                Map.of("min_file_size_bytes", "-1"),
                Map.of("target_file_size_bytes", "100", "min_file_size_bytes", "101"),
                Map.of("max_deleted_rows_ratio", "-0.01"),
                Map.of("max_deleted_rows_ratio", "1.01"),
                Map.of("max_deleted_rows_ratio", "NaN"),
                Map.of("dry_run", "yes"),
                Map.of("full", "1"),
                Map.of("zorder_by", " "),
                Map.of("zorder_by", "a,,b"),
                Map.of("zorder_by", "a, A"))) {
            Assertions.assertThrows(DorisConnectorException.class,
                    () -> DeltaOptimizePlanner.parseRequest(bad), bad.toString());
        }
    }

    @Test
    void dispatchAndScope() {
        table = warehouse.resolve("db/t");
        location = table.toUri().toString();
        DeltaLakeTableHandle handle = new DeltaLakeTableHandle("db", "t", create());
        var ops = new DeltaLakeProcedureOps(runtime,
                DeltaLakeCatalogProperties.of(Map.of("warehouse", warehouse.toString())), null);
        Assertions.assertEquals(ProcedureExecutionMode.SINGLE_CALL, ops.getExecutionMode("RESTORE"));
        Assertions.assertEquals(ProcedureExecutionMode.SINGLE_CALL, ops.getExecutionMode("VACUUM"));
        Assertions.assertEquals(ProcedureExecutionMode.DISTRIBUTED, ops.getExecutionMode("OPTIMIZE"));
        var vacuumResult = ops.execute(null, handle, "VaCuUm", Map.of(), null, List.of());
        Assertions.assertEquals(1, vacuumResult.getRows().size());
        Assertions.assertEquals("0", vacuumResult.getRows().get(0).get(1));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.execute(null, handle, "VaCuUm", Map.of("bad", "1"), null, List.of()));
        var session = new TestingConnectorSession("opt-scope");
        Assertions.assertTrue(ops.planRewrite(session, handle, "OPTIMIZE", Map.of(), null, List.of()).isEmpty());
        var zeroOpt = ops.buildSessionRewriteResult(session, handle, "OPTIMIZE", null, null).orElseThrow();
        Assertions.assertEquals(1, zeroOpt.getRows().size());
        Assertions.assertEquals(9, zeroOpt.getResultSchema().size());
        Assertions.assertEquals("0", zeroOpt.getRows().get(0).get(1));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(session, handle, "OPTIMIZE", Map.of("bad", "1"), null, List.of()));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(session, handle, "OPTIMIZE", Map.of(), null, List.of("p")));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.planRewrite(session, handle.asSystemTable(DeltaLakeTableKind.HISTORY),
                        "OPTIMIZE", Map.of(), null, List.of()));
        Assertions.assertTrue(Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.execute(null, handle, "bad", Map.of(), null, List.of())).getMessage().contains("Unknown"));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.execute(null, handle, "restore", Map.of("version", "0"), null, List.of("p")));
        Assertions.assertThrows(DorisConnectorException.class,
                () -> ops.execute(null, handle, "vacuum", Map.of(), null, List.of("p")));
        Assertions.assertThrows(DorisConnectorException.class, () -> ops.execute(null,
                handle.asSystemTable(DeltaLakeTableKind.HISTORY), "restore", Map.of("version", "0"), null, List.of()));
        Assertions.assertThrows(DorisConnectorException.class, () -> ops.execute(null,
                handle.asSystemTable(DeltaLakeTableKind.HISTORY), "vacuum", Map.of(), null, List.of()));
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
