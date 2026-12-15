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

import org.apache.doris.connector.spi.DorisConnectorException;

import org.apache.iceberg.io.StorageCredential;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

public class IcebergScanCredentialResolverTest {

    private static final UnaryOperator<String> S3A_TO_S3 =
            uri -> uri.startsWith("s3a://") ? "s3://" + uri.substring("s3a://".length()) : uri;

    @Test
    public void matchesLongestPrefixAndStripsPlanId() {
        StorageCredential broad = StorageCredential.create("s3://bucket/warehouse",
                Map.of("s3.access-key-id", "broad-ak", "s3.secret-access-key", "broad-sk"));
        StorageCredential specific = StorageCredential.create("s3://bucket/warehouse/db/t/data",
                Map.of("s3.access-key-id", "scan-ak", "s3.secret-access-key", "scan-sk",
                        IcebergScanCredentialResolver.REST_SCAN_PLAN_ID_KEY, "secret-plan-id"));

        Map<String, String> resolved = IcebergScanCredentialResolver.resolveForPaths(
                List.of(broad, specific),
                Map.of("s3.endpoint", "http://minio:9000", "s3.session-token", "old-token",
                        IcebergScanCredentialResolver.REST_SCAN_PLAN_ID_KEY, "secret-plan-id"),
                List.of("s3a://bucket/warehouse/db/t/data/part-0.parquet"),
                ignored -> S3A_TO_S3, "db.t");

        Assertions.assertEquals("scan-ak", resolved.get("s3.access-key-id"));
        Assertions.assertEquals("scan-sk", resolved.get("s3.secret-access-key"));
        Assertions.assertEquals("http://minio:9000", resolved.get("s3.endpoint"));
        Assertions.assertFalse(resolved.containsKey("s3.session-token"));
        Assertions.assertFalse(resolved.containsKey(IcebergScanCredentialResolver.REST_SCAN_PLAN_ID_KEY));
    }

    @Test
    public void matchesWithOnlyThePlanEndpointAndSkipsEmptyPlans() {
        StorageCredential data = StorageCredential.create("s3://bucket/data",
                Map.of("s3.endpoint", "http://plan", "s3.access-key-id", "new"));
        StorageCredential other = StorageCredential.create("s3://bucket/other", Map.of("s3.access-key-id", "old"));
        Map<String, String> resolved = IcebergScanCredentialResolver.resolveForPaths(
                List.of(data, other), Map.of(), List.of("s3a://bucket/data/f.parquet"), config -> {
                    Assertions.assertEquals("http://plan", config.get("s3.endpoint"));
                    return S3A_TO_S3;
                }, "db.t");
        Assertions.assertEquals(data.config(), resolved);
        Assertions.assertTrue(IcebergScanCredentialResolver.resolveForPaths(
                List.of(data, other), Map.of(), List.of(), ignored -> Assertions.fail(), "db.t").isEmpty());
    }

    @Test
    public void planRegionOverridesBothCatalogAliases() {
        for (String regionKey : List.of("s3.region", "client.region")) {
            StorageCredential credential = StorageCredential.create("s3://bucket/",
                    Map.of(regionKey, "eu-west-1", "s3.access-key-id", "scan"));
            Map<String, String> resolved = IcebergScanCredentialResolver.resolveForPaths(
                    List.of(credential), Map.of("s3.region", "us-east-1", "client.region", "us-east-2"),
                    List.of("s3://bucket/data/f"), ignored -> S3A_TO_S3, "db.t");
            Assertions.assertEquals("eu-west-1", resolved.get("s3.region"));
            Assertions.assertFalse(resolved.containsKey("client.region"));
        }
    }

    @Test
    public void allowsMultiplePrefixesWithIdenticalConfig() {
        Map<String, String> shared = Map.of("s3.access-key-id", "ak1", "s3.secret-access-key", "sk1");
        StorageCredential dataPrefix = StorageCredential.create("s3://bucket/data", shared);
        StorageCredential deletePrefix = StorageCredential.create("s3://bucket/deletes", shared);

        Map<String, String> resolved = IcebergScanCredentialResolver.resolveForPaths(
                List.of(dataPrefix, deletePrefix), Map.of(),
                List.of("s3://bucket/data/f1.parquet", "s3://bucket/deletes/d1.parquet"),
                ignored -> S3A_TO_S3, "db.t");

        Assertions.assertEquals("ak1", resolved.get("s3.access-key-id"));
        Assertions.assertEquals("sk1", resolved.get("s3.secret-access-key"));
    }

    @Test
    public void rejectsDistinctMatchedConfigsAndUnmatchedPaths() {
        StorageCredential c1 = StorageCredential.create("s3://bucket/a",
                Map.of("s3.access-key-id", "ak1", "s3.secret-access-key", "sk1"));
        StorageCredential c2 = StorageCredential.create("s3://bucket/b",
                Map.of("s3.access-key-id", "ak2", "s3.secret-access-key", "sk2"));

        Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergScanCredentialResolver.resolveForPaths(
                        List.of(c1, c2), Map.of(),
                        List.of("s3://bucket/a/f1.parquet", "s3://bucket/b/f2.parquet"),
                        ignored -> S3A_TO_S3, "db.t"));

        Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergScanCredentialResolver.resolveForPaths(
                        List.of(c1), Map.of(),
                        List.of("s3://bucket/other/f1.parquet"),
                        ignored -> S3A_TO_S3, "db.t"));

        StorageCredential duplicate = StorageCredential.create("s3a://bucket/a", c2.config());
        Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergScanCredentialResolver.resolveForPaths(
                        List.of(c1, duplicate), Map.of(), List.of("s3://bucket/a/file"), ignored -> S3A_TO_S3, "db.t"));

        // Prefix boundary check: s3://bucket/a must not match s3://bucket/ab/f1.parquet.
        Assertions.assertThrows(DorisConnectorException.class,
                () -> IcebergScanCredentialResolver.resolveForPaths(
                        List.of(c1), Map.of(),
                        List.of("s3://bucket/ab/f1.parquet"),
                        ignored -> S3A_TO_S3, "db.t"));
    }
}
