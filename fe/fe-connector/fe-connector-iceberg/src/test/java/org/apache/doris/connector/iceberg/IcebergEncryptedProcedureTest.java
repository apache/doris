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

package org.apache.doris.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.Table;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;

class IcebergEncryptedProcedureTest {
    @ParameterizedTest
    @ValueSource(strings = {"rewrite_manifests", "expire_snapshots", "rollback_to_snapshot", "remove_orphan_files"})
    void encryptedMaintenanceCannotMutateSdkSnapshots(String procedure) {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture()) {
            long first = fixture.current().currentSnapshot().snapshotId();
            fixture.appendPlainFile("second");
            Table table = new BaseTable(fixture, "db.encrypted");
            long current = table.currentSnapshot().snapshotId();
            List<String> manifests = table.currentSnapshot().allManifests(table.io()).stream()
                    .map(org.apache.iceberg.ManifestFile::path).sorted().toList();
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergProcedureOps procedures = new IcebergProcedureOps(Map.of(), ops, null);
            Map<String, String> arguments = switch (procedure) {
                case "expire_snapshots" -> Map.of("snapshot_ids", Long.toString(first));
                case "rollback_to_snapshot" -> Map.of("snapshot_id", Long.toString(first));
                case "remove_orphan_files" -> Map.of("older_than", "0", "dry_run", "false");
                default -> Map.of();
            };
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> procedures.execute(null, new IcebergTableHandle("db", "encrypted"), procedure,
                            arguments, null, List.of()));
            Assertions.assertTrue(failure.getMessage().contains("WRITE_UNAVAILABLE"), failure.getMessage());
            Assertions.assertEquals(current, table.currentSnapshot().snapshotId());
            Assertions.assertNotNull(table.snapshot(first));
            Assertions.assertEquals(manifests, table.currentSnapshot().allManifests(table.io()).stream()
                    .map(org.apache.iceberg.ManifestFile::path).sorted().toList());
            manifests.forEach(path -> Assertions.assertTrue(table.io().newInputFile(path).exists()));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {3, 4})
    void encryptedRewriteIsRejectedBeforeEmptyGroupPlanning(int version) {
        try (EncryptedManifestFixture fixture = new EncryptedManifestFixture(version)) {
            Table table = new BaseTable(fixture, "db.encrypted");
            RecordingIcebergCatalogOps ops = new RecordingIcebergCatalogOps();
            ops.table = table;
            IcebergProcedureOps procedures = new IcebergProcedureOps(Map.of(), ops, null);
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> procedures.planRewrite(null, new IcebergTableHandle("db", "encrypted"),
                            "rewrite_data_files", Map.of(), null, List.of()));
            Assertions.assertTrue(failure.getMessage().contains("WRITE_UNAVAILABLE"), failure.getMessage());
        }
    }
}
