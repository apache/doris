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

package org.apache.doris.connector.hudi;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorSession;
import org.apache.doris.connector.spi.ConnectorTableSchema;
import org.apache.doris.connector.spi.ConnectorType;
import org.apache.doris.connector.spi.DorisConnectorException;
import org.apache.doris.connector.spi.handle.ConnectorColumnHandle;
import org.apache.doris.connector.spi.handle.ConnectorTableHandle;
import org.apache.doris.connector.spi.mvcc.ConnectorMvccSnapshot;
import org.apache.doris.connector.spi.scan.ConnectorScanRange;
import org.apache.doris.connector.spi.scan.ConnectorScanRequest;
import org.apache.doris.connector.spi.scan.ScanNodePropertyKeys;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Tests the {@code force_jni_scanner} escape hatch (legacy {@code HudiScanNode.canUseNativeReader()} /
 * {@code setScanParams} parity): reading the session flag and suppressing the no-delta-log native downgrade so a
 * native-eligible slice still reads via the JNI reader.
 */
public class HudiForceJniTest {

    @Test
    public void lazyMorScanAdvertisesNativeParquetBeforeRangesArrive() {
        HudiScanPlanProvider provider = new HudiScanPlanProvider(Collections.emptyMap(), null);
        // Only a Parquet table can hold a log-free native Parquet slice; ORC and HFile MOR tables must not
        // advertise the contract (branch-4.x #68441).
        for (String inputFormat : Arrays.asList("org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
                "org.apache.hudi.hadoop.realtime.HoodieParquetRealtimeInputFormat",
                "org.apache.hudi.hadoop.realtime.HoodieOrcRealtimeInputFormat",
                "org.apache.hudi.hadoop.realtime.HoodieHFileRealtimeInputFormat")) {
            HudiTableHandle table = new HudiTableHandle.Builder("db", "t", "s3://bucket/t", "MERGE_ON_READ")
                    .inputFormat(inputFormat).build();
            boolean parquet = inputFormat.contains("Parquet");
            for (boolean forceJni : Arrays.asList(false, true)) {
                Map<String, String> properties = provider.getScanNodeProperties(
                        sessionWithProps(Collections.singletonMap("force_jni_scanner", Boolean.toString(forceJni))),
                        table, Collections.emptyList(), Optional.empty());
                TFileScanRangeParams params = new TFileScanRangeParams();
                provider.populateScanLevelParams(params, properties);
                Assertions.assertEquals(!forceJni && parquet, params.isContainsNativeParquet(),
                        inputFormat + ", force_jni_scanner=" + forceJni);
            }
        }
    }

    @Test
    public void uuidJniScanRejectsUnverifiedBackendsBeforePlanning() {
        HudiScanPlanProvider provider = new HudiScanPlanProvider(Collections.emptyMap(), null);
        HudiTableHandle table = new HudiTableHandle.Builder("db", "t", "s3://bucket/t", "MERGE_ON_READ").build();
        ConnectorSession session = sessionWithProps(Collections.singletonMap("force_jni_scanner", "true"));
        DorisConnectorException error = Assertions.assertThrows(DorisConnectorException.class,
                () -> provider.planScan(session, ConnectorScanRequest.builder(table,
                        Collections.singletonList(new HudiColumnHandle("u", "UUID", false, 0))).build()));
        Assertions.assertTrue(error.getMessage().contains("hudi-uuid-reader"), error.getMessage());
    }

    @Test
    public void nestedUuidProjectionRequiresCapabilityForNativeAndJniPlanning() {
        ConnectorType uuid = ConnectorType.of("UUID");
        for (ConnectorType type : Arrays.asList(uuid, ConnectorType.arrayOf(uuid),
                ConnectorType.mapOf(uuid, ConnectorType.of("STRING")),
                ConnectorType.mapOf(ConnectorType.of("STRING"), ConnectorType.arrayOf(uuid)),
                ConnectorType.structOf(Collections.singletonList("ids"),
                        Collections.singletonList(ConnectorType.arrayOf(uuid))))) {
            HudiTableHandle table = new HudiTableHandle.Builder("db", "t", "s3://bucket/t", "COPY_ON_WRITE").build();
            HudiConnectorMetadata metadata = new HudiConnectorMetadata(null, HudiTestProperties.minimal(),
                    HudiMetaClientExecutor.inline()) {
                @Override
                public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle) {
                    return new ConnectorTableSchema("t", Arrays.asList(
                            new ConnectorColumn("value", type, null, true, null),
                            new ConnectorColumn("id", ConnectorType.of("INT"), null, true, null)),
                            "hudi", Collections.emptyMap());
                }
            };
            List<ConnectorColumnHandle> columns = Collections.singletonList(
                    metadata.getColumnHandles(null, table).get("value"));
            Assertions.assertTrue(((HudiColumnHandle) columns.get(0)).requiresUuidReader());
            for (boolean forceJni : Arrays.asList(false, true)) {
                Map<String, String> properties = Collections.singletonMap("force_jni_scanner", String.valueOf(forceJni));
                CompatibilityProvider provider = new CompatibilityProvider();
                ConnectorSession legacy = sessionWithProps(properties);
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(legacy, ConnectorScanRequest.builder(table, columns).build()));
                ConnectorSession capable = sessionWithProps(properties, Collections.singleton("hudi-uuid-reader"));
                Map<String, String> scanProperties = provider.getScanNodeProperties(
                        capable, table, columns, Optional.empty());
                Assertions.assertEquals("Hudi UUID reads",
                        scanProperties.get(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
                // The actual request intersection is authoritative, even if a session previously saw support.
                Assertions.assertThrows(DorisConnectorException.class,
                        () -> provider.planScan(capable, ConnectorScanRequest.builder(table, columns).build()));
                Assertions.assertEquals(0, provider.planned);
                provider.planScan(capable, ConnectorScanRequest.builder(table, columns)
                        .backendCapabilities(Collections.singleton("hudi-uuid-reader")).build());
                Assertions.assertEquals(1, provider.planned);
                List<ConnectorColumnHandle> ordinary = Collections.singletonList(
                        metadata.getColumnHandles(null, table).get("id"));
                Assertions.assertFalse(provider.getScanNodeProperties(legacy, table, ordinary, Optional.empty())
                        .containsKey(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
                provider.planScan(legacy, ConnectorScanRequest.builder(table, ordinary).build());
                Assertions.assertEquals(2, provider.planned);
            }
        }
    }

    @Test
    public void preProjectionPropertiesDoNotBlockOrdinaryReadsOnLegacyBackends() {
        HudiTableHandle table = new HudiTableHandle.Builder("db", "t", "s3://bucket/t", "COPY_ON_WRITE").build();
        ConnectorColumnHandle id = new HudiColumnHandle("id", "INT", false, 0);
        ConnectorColumnHandle uuid = new HudiColumnHandle("u", ConnectorType.arrayOf(ConnectorType.of("UUID")), false, 1);
        for (boolean forceJni : Arrays.asList(false, true)) {
            CompatibilityProvider provider = new CompatibilityProvider();
            ConnectorSession legacy = sessionWithProps(Map.of("force_jni_scanner", String.valueOf(forceJni)));
            // initSchemaParams can request properties before Nereids removes the unread UUID slot.
            Assertions.assertDoesNotThrow(() -> provider.getScanNodeProperties(
                    legacy, table, Arrays.asList(id, uuid), Optional.empty()));
            Map<String, String> finalized = provider.getScanNodeProperties(
                    legacy, table, Collections.singletonList(id), Optional.empty());
            Assertions.assertFalse(finalized.containsKey(ScanNodePropertyKeys.REQUIRED_CURRENT_BACKEND_SEMANTICS));
            provider.planScan(legacy, ConnectorScanRequest.builder(table, Collections.singletonList(id)).build());
            Assertions.assertEquals(1, provider.planned);
            Assertions.assertThrows(DorisConnectorException.class, () -> provider.planScan(
                    legacy, ConnectorScanRequest.builder(table, Collections.singletonList(uuid)).build()));
            Assertions.assertEquals(1, provider.planned);
        }
    }

    @Test
    public void historicalUuidHandlesUseThePinnedSchemaForAdmission() {
        HudiTableHandle table = new HudiTableHandle.Builder("db", "t", "s3://bucket/t", "COPY_ON_WRITE").build();
        HudiConnectorMetadata metadata = new HudiConnectorMetadata(null, HudiTestProperties.minimal(),
                HudiMetaClientExecutor.inline()) {
            @Override
            public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle) {
                return fixtureSchema(ConnectorType.of("STRING"));
            }

            @Override
            public ConnectorTableSchema getTableSchema(ConnectorSession session, ConnectorTableHandle handle,
                    ConnectorMvccSnapshot snapshot) {
                return fixtureSchema(ConnectorType.arrayOf(ConnectorType.of("UUID")));
            }

            private ConnectorTableSchema fixtureSchema(ConnectorType type) {
                return new ConnectorTableSchema("t", Collections.singletonList(
                        new ConnectorColumn("value", type, null, true, null)), "hudi", Collections.emptyMap());
            }
        };
        HudiColumnHandle latest = (HudiColumnHandle) metadata.getColumnHandles(null, table).get("value");
        Assertions.assertFalse(latest.requiresUuidReader());
        HudiColumnHandle historical = (HudiColumnHandle) metadata.getColumnHandles(null, table,
                ConnectorMvccSnapshot.builder().snapshotId(1).schemaId(1).build()).get("value");
        Assertions.assertTrue(historical.requiresUuidReader());
        Assertions.assertThrows(DorisConnectorException.class, () -> new CompatibilityProvider()
                .planScan(sessionWithProps(Collections.emptyMap()), ConnectorScanRequest.builder(table,
                        Collections.singletonList(historical)).build()));
    }

    private static final class CompatibilityProvider extends HudiScanPlanProvider {
        private int planned;

        private CompatibilityProvider() {
            super(Collections.emptyMap(), null);
        }

        @Override
        HudiStatementTable resolveHudiTable(ConnectorSession session, HudiTableHandle table) {
            return null;
        }

        @Override
        Optional<String> schemaEvolutionDict(HudiStatementTable table, HudiTableHandle handle,
                List<ConnectorColumnHandle> columns) {
            return Optional.empty();
        }

        @Override
        List<ConnectorScanRange> doPlanScan(ConnectorSession session, ConnectorScanRequest request) {
            planned++;
            return Collections.emptyList();
        }
    }

    @Test
    public void sessionFlagTrueEnablesForceJni() {
        // Pins the EXACT session key ("force_jni_scanner", same key the paimon connector reads and byte-identical
        // to SessionVariable.FORCE_JNI_SCANNER). MUTATION: wrong key -> red.
        Assertions.assertTrue(HudiScanPlanProvider.isForceJniScannerEnabled(
                sessionWithProps(Collections.singletonMap("force_jni_scanner", "true"))));
    }

    @Test
    public void sessionFlagUnsetDefaultsFalse() {
        // Default false (legacy default): normal reads must be unaffected. MUTATION: defaulting true -> red.
        Assertions.assertFalse(HudiScanPlanProvider.isForceJniScannerEnabled(
                sessionWithProps(Collections.emptyMap())));
    }

    @Test
    public void sessionFlagExplicitFalseIsFalse() {
        Assertions.assertFalse(HudiScanPlanProvider.isForceJniScannerEnabled(
                sessionWithProps(Collections.singletonMap("force_jni_scanner", "false"))));
    }

    @Test
    public void nullSessionDefaultsFalse() {
        Assertions.assertFalse(HudiScanPlanProvider.isForceJniScannerEnabled(null));
    }

    @Test
    public void forceJniSuppressesNoDeltaLogNativeDowngrade() {
        // A no-delta-log slice with a parquet base file that would normally downgrade to the native reader must
        // STAY on JNI when force_jni was engaged at plan time. This is the escape hatch's whole point.
        HudiScanRange range = noDeltaLogParquetRange(true);

        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        range.populateRangeParams(formatDesc, rangeDesc);

        Assertions.assertEquals(TFileFormatType.FORMAT_JNI, rangeDesc.getFormatType(),
                "force_jni must keep the slice on the JNI reader (explicit FORMAT_JNI), not the native reader");
        Assertions.assertTrue(formatDesc.getHudiParams().isSetColumnNames(),
                "JNI fileDesc fields must be set when the slice stays on JNI");
        Assertions.assertEquals("20240101000000000", formatDesc.getHudiParams().getInstantTime());
    }

    @Test
    public void withoutForceJniNoDeltaLogDowngradesToNative() {
        // The paired contrast: SAME inputs, force_jni off -> the no-log slice downgrades to native parquet and
        // sets no JNI fields. Together these pin that the ONLY difference is the force_jni flag.
        HudiScanRange range = noDeltaLogParquetRange(false);

        TTableFormatFileDesc formatDesc = new TTableFormatFileDesc();
        TFileRangeDesc rangeDesc = new TFileRangeDesc();
        range.populateRangeParams(formatDesc, rangeDesc);

        Assertions.assertEquals(TFileFormatType.FORMAT_PARQUET, rangeDesc.getFormatType(),
                "without force_jni a no-log parquet slice downgrades to the native reader");
        Assertions.assertFalse(formatDesc.getHudiParams().isSetColumnNames(),
                "native downgrade must not set JNI fileDesc fields");
    }

    private static HudiScanRange noDeltaLogParquetRange(boolean forceJni) {
        return new HudiScanRange.Builder()
                .path("s3://bucket/t/base.parquet")
                .fileFormat("jni")
                .instantTime("20240101000000000")
                .serde("serde")
                .inputFormat("fmt")
                .basePath("s3://bucket/t")
                .dataFilePath("s3://bucket/t/base.parquet")
                .dataFileLength(456L)
                .columnNames(Arrays.asList("x"))
                .columnTypes(Arrays.asList("int"))
                .forceJni(forceJni)
                .build();
    }

    private static ConnectorSession sessionWithProps(Map<String, String> sessionProps) {
        return sessionWithProps(sessionProps, Collections.emptySet());
    }

    private static ConnectorSession sessionWithProps(Map<String, String> sessionProps, Set<String> capabilities) {
        return new ConnectorSession() {
            @Override
            public Set<String> getBackendCapabilities() {
                return capabilities;
            }

            @Override
            public String getQueryId() {
                return "q";
            }

            @Override
            public String getUser() {
                return "u";
            }

            @Override
            public String getTimeZone() {
                return "UTC";
            }

            @Override
            public String getLocale() {
                return "en_US";
            }

            @Override
            public long getCatalogId() {
                return 0;
            }

            @Override
            public String getCatalogName() {
                return "c";
            }

            @Override
            public <T> T getProperty(String name, Class<T> type) {
                return null;
            }

            @Override
            public Map<String, String> getCatalogProperties() {
                return Collections.emptyMap();
            }

            @Override
            public Map<String, String> getSessionProperties() {
                return sessionProps;
            }
        };
    }
}
