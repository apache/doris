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

package org.apache.doris.datasource.scan;

import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.analysis.SlotId;
import org.apache.doris.analysis.TupleDescriptor;
import org.apache.doris.analysis.TupleId;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.FunctionGenTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.UserException;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;
import org.apache.doris.datasource.split.FileSplit;
import org.apache.doris.planner.PlanNodeId;
import org.apache.doris.planner.ScanContext;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.spi.Split;
import org.apache.doris.system.Backend;
import org.apache.doris.tablefunction.ExternalFileTableValuedFunction;
import org.apache.doris.tablefunction.FileTableValuedFunction;
import org.apache.doris.tablefunction.PluginDrivenQueryTableValueFunction;
import org.apache.doris.thrift.TColumnCategory;
import org.apache.doris.thrift.TExpr;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TFileFormatType;
import org.apache.doris.thrift.TFileRangeDesc;
import org.apache.doris.thrift.TFileScanRangeParams;
import org.apache.doris.thrift.TFileScanSlotInfo;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TPushAggOp;
import org.apache.doris.thrift.TTableFormatFileDesc;

import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class FileQueryScanNodeTest {
    private static final long MB = 1024L * 1024L;
    private static final Method UPDATE_REQUIRED_SLOTS_METHOD;

    static {
        try {
            UPDATE_REQUIRED_SLOTS_METHOD = FileQueryScanNode.class.getDeclaredMethod("updateRequiredSlots");
            UPDATE_REQUIRED_SLOTS_METHOD.setAccessible(true);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }

    private TableIf table;

    private static class TestFileQueryScanNode extends FileQueryScanNode {
        private TableIf targetTable;
        private boolean applyColumnDefaultsOnRead = true;

        TestFileQueryScanNode(SessionVariable sv) {
            super(new PlanNodeId(0), new TupleDescriptor(new TupleId(0)), "test", ScanContext.EMPTY, false, sv);
        }

        TupleDescriptor getTupleDescriptor() {
            return desc;
        }

        void setTargetTable(TableIf targetTable) {
            this.targetTable = targetTable;
        }

        void initSchemaParamsForTest() throws UserException {
            initSchemaParams();
        }

        void setApplyColumnDefaultsOnRead(boolean applyColumnDefaultsOnRead) {
            this.applyColumnDefaultsOnRead = applyColumnDefaultsOnRead;
        }

        @Override
        protected boolean applyColumnDefaultsOnRead() {
            return applyColumnDefaultsOnRead;
        }

        @Override
        protected TFileFormatType getFileFormatType() throws UserException {
            return TFileFormatType.FORMAT_ORC;
        }

        @Override
        protected List<String> getPathPartitionKeys() throws UserException {
            return Collections.emptyList();
        }

        @Override
        protected TableIf getTargetTable() throws UserException {
            return targetTable;
        }

        @Override
        protected Map<String, String> getLocationProperties() throws UserException {
            return Collections.emptyMap();
        }
    }

    @Test
    public void formatPropertiesSurviveRepeatedStoragePopulation() throws Exception {
        Method method = FileQueryScanNode.class.getDeclaredMethod("setLocationPropertiesIfNecessary",
                Backend.class, TFileType.class, Map.class);
        method.setAccessible(true);
        String literal = "{\"type\":\"record\",\"name\":\"r\",\"fields\":[]}";
        Map<String, String> storageProperties = Map.of("fs.defaultFS", "hdfs://namenode");
        for (TFileType storage : Arrays.asList(TFileType.FILE_HDFS, TFileType.FILE_S3,
                TFileType.FILE_LOCAL, TFileType.FILE_BROKER)) {
            TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
            node.params = new TFileScanRangeParams();
            node.params.setBrokerAddresses(List.of(new TNetworkAddress("broker", 8000)));
            method.invoke(node, null, storage, storageProperties);
            node.params.setProperties(new HashMap<>(node.params.isSetProperties()
                    ? node.params.getProperties() : Map.of()));
            node.params.putToProperties("avro.schema.literal", literal);
            method.invoke(node, null, storage, storageProperties);
            TFileScanRangeParams decoded = new TFileScanRangeParams();
            new TDeserializer().deserialize(decoded, new TSerializer().serialize(node.params));
            Assertions.assertEquals(literal, decoded.getProperties().get("avro.schema.literal"));
            if (storage == TFileType.FILE_HDFS || storage == TFileType.FILE_BROKER) {
                Assertions.assertTrue(decoded.getHdfsParams().getHdfsConf().stream()
                        .noneMatch(conf -> "avro.schema.literal".equals(conf.getKey())));
            } else {
                Assertions.assertEquals("hdfs://namenode", decoded.getProperties().get("fs.defaultFS"));
            }
        }
    }

    @Test
    public void scanParamsAreReadyBeforeSplitProduction() throws Exception {
        SessionVariable sv = new SessionVariable();
        sv.setEnableFileCache(false);
        ConnectContext previous = ConnectContext.get();
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(sv);
        Mockito.when(context.getExecTimeoutS()).thenReturn(60);
        Mockito.doCallRealMethod().when(context).setThreadLocalInfo();
        context.setThreadLocalInfo();
        try {
            for (boolean batch : List.of(false, true)) {
                Map<String, String> storage = new HashMap<>(Map.of("storage.setting", "value"));
                boolean[] entered = {false};
                TestFileQueryScanNode node = new TestFileQueryScanNode(sv) {
                    @Override
                    protected TFileFormatType getFileFormatType() {
                        return TFileFormatType.FORMAT_AVRO;
                    }

                    @Override
                    protected Map<String, String> getLocationProperties() {
                        return storage;
                    }

                    @Override
                    public boolean isBatchMode() {
                        return batch;
                    }

                    @Override
                    protected void prepareScanRangeParams(Map<String, String> locationProperties) {
                        params.putToProperties("reader.setting", "schema");
                    }

                    private void inspectBeforeProduction() {
                        entered[0] = true;
                        Assertions.assertNotNull(params.getProperties());
                        Assertions.assertEquals("value", params.getProperties().get("storage.setting"));
                        Assertions.assertEquals("schema", params.getProperties().get("reader.setting"));
                        Assertions.assertNotSame(storage, params.getProperties());
                    }

                    @Override
                    public List<Split> getSplits(int numBackends) {
                        inspectBeforeProduction();
                        return List.of();
                    }

                    @Override
                    public void startSplit(int numBackends) throws UserException {
                        inspectBeforeProduction();
                        throw new UserException("stop after checking producer initialization");
                    }
                };
                node.params = new TFileScanRangeParams();
                if (batch) {
                    UserException stopped = Assertions.assertThrows(UserException.class, node::createScanRangeLocations);
                    Assertions.assertTrue(stopped.getMessage().contains("stop after checking producer initialization"));
                } else {
                    node.createScanRangeLocations();
                }
                Assertions.assertTrue(entered[0]);
            }
        } finally {
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

    @BeforeEach
    public void setUp() {
        table = Mockito.mock(TableIf.class);
        Mockito.when(table.getName()).thenReturn("test_table");
    }

    @Test
    public void testEligibleFileRangeCarriesBeSplitSize() {
        SessionVariable sv = new SessionVariable();
        sv.setFileSplitSize(16 * MB);
        sv.setFileSplitSizeOnBe(96 * MB);

        TFileRangeDesc range = new TFileRangeDesc();
        range.setFormatType(TFileFormatType.FORMAT_PARQUET);
        FileQueryScanNode.setTargetSplitSize(range, sv);
        Assertions.assertTrue(range.isSetTargetSplitSize());
        Assertions.assertEquals(96 * MB, range.getTargetSplitSize());
    }

    @Test
    public void testIneligibleFileRangeOmitsBeSplitSize() {
        SessionVariable sv = new SessionVariable();

        TFileRangeDesc range = new TFileRangeDesc();
        range.setFormatType(TFileFormatType.FORMAT_CSV_PLAIN);
        FileQueryScanNode.setTargetSplitSize(range, sv);
        Assertions.assertFalse(range.isSetTargetSplitSize());
    }

    @Test
    public void testMetadataCountRangesOmitBeSplitSize() {
        SessionVariable sv = new SessionVariable();
        TFileRangeDesc countRange = new TFileRangeDesc();
        countRange.setFormatType(TFileFormatType.FORMAT_PARQUET);
        TTableFormatFileDesc metadataCount = new TTableFormatFileDesc();
        metadataCount.setTableLevelRowCount(10);
        countRange.setTableFormatParams(metadataCount);
        FileQueryScanNode.setTargetSplitSize(countRange, sv);
        Assertions.assertFalse(countRange.isSetTargetSplitSize());
    }

    @Test
    public void testEligibleFileUsesDedicatedFeCoarseSplitSize() {
        SessionVariable sv = new SessionVariable();
        sv.setFileSplitSize(16 * MB);
        sv.setFileSplitSizeOnFe(512 * MB);
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);

        Assertions.assertEquals(512 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_ORC, true));
    }

    @Test
    public void avroKeepsFeFallbackWithoutAdvertisingBeRefinement() {
        SessionVariable sv = new SessionVariable();
        sv.setFileSplitSizeOnFe(512 * MB);
        sv.setFileSplitSizeOnBe(96 * MB);
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_AVRO, true));
        TFileRangeDesc range = new TFileRangeDesc();
        range.setFormatType(TFileFormatType.FORMAT_AVRO);
        FileQueryScanNode.setTargetSplitSize(range, sv);
        Assertions.assertFalse(range.isSetTargetSplitSize());
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_AVRO, false));
        sv.maxFileScannersConcurrency = 1;
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_AVRO, true));
        sv.maxFileScannersConcurrency = 16;
        for (long value : new long[] {0, -1}) {
            sv.setFileSplitSizeOnBe(value);
            Assertions.assertEquals(16 * MB,
                    node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_AVRO, true));
            sv.setFileSplitSizeOnBe(96 * MB);
            sv.setFileSplitSizeOnFe(value);
            Assertions.assertEquals(16 * MB,
                    node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_AVRO, true));
            sv.setFileSplitSizeOnFe(512 * MB);
        }
        node.setLimit(100);
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_AVRO, true));
    }

    @Test
    public void testIneligibleFileKeepsLegacyFeSplitSize() {
        SessionVariable sv = new SessionVariable();
        sv.setFileSplitSizeOnFe(512 * MB);
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);

        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_CSV_PLAIN, true));
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_PARQUET, false));

        sv.enableFileScannerV2 = false;
        Assertions.assertEquals(512 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_PARQUET, true));

        sv.enableFileScannerV2 = true;
        sv.maxFileScannersConcurrency = 1;
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_PARQUET, true));

        TFileRangeDesc range = new TFileRangeDesc();
        range.setFormatType(TFileFormatType.FORMAT_PARQUET);
        FileQueryScanNode.setTargetSplitSize(range, sv);
        Assertions.assertFalse(range.isSetTargetSplitSize());

        sv.maxFileScannersConcurrency = 16;
        node.setLimit(100);
        Assertions.assertEquals(16 * MB,
                node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_PARQUET, true));
    }

    @Test
    public void testDedicatedSplitSizesHaveCoarseAndFineDefaults() {
        SessionVariable sv = new SessionVariable();
        Assertions.assertEquals(512 * MB, sv.getFileSplitSizeOnFe());
        Assertions.assertEquals(64 * MB, sv.getFileSplitSizeOnBe());
    }

    @Test
    public void nativeByteRangesRetainMetadataAndNonzeroOffsetAcrossBackends() throws Exception {
        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.params = new TFileScanRangeParams();
        node.params.setFormatType(TFileFormatType.FORMAT_PARQUET);
        FileSplit original = new FileSplit(LocationPath.of("s3://bucket/native.parquet"),
                100 * MB, 400 * MB, 800 * MB, 17, new String[] {"192.0.2.1"}, List.of("7"));
        List<Split> splits = new ArrayList<>(node.splitForBackendParallelism(List.of(original), 3));
        Assertions.assertEquals(3, splits.size());
        splits.sort(Comparator.comparingLong(Split::getStart));
        long next = 100 * MB;
        for (Split split : splits) {
            FileSplit file = (FileSplit) split;
            Assertions.assertEquals(next, file.getStart());
            Assertions.assertSame(original.getPath(), file.getPath());
            Assertions.assertEquals(800 * MB, file.getFileLength());
            Assertions.assertEquals(17, file.getModificationTime());
            Assertions.assertArrayEquals(original.getHosts(), file.getHosts());
            Assertions.assertEquals(List.of("7"), file.getPartitionValues());
            next += file.getLength();
        }
        Assertions.assertEquals(500 * MB, next);
        Assertions.assertEquals(100 * MB, original.getStart());
        Assertions.assertEquals(400 * MB, original.getLength());
    }

    @Test
    public void backendPlacementPreservesSerialDisabledCountAndCompressedRanges() throws Exception {
        for (int mode = 0; mode < 5; mode++) {
            SessionVariable variables = new SessionVariable();
            TestFileQueryScanNode node = new TestFileQueryScanNode(variables);
            node.params = new TFileScanRangeParams();
            node.params.setFormatType(TFileFormatType.FORMAT_PARQUET);
            switch (mode) {
                case 0:
                    variables.maxFileScannersConcurrency = 1;
                    break;
                case 1:
                    variables.setFileSplitSizeOnFe(0);
                    break;
                case 2:
                    variables.setFileSplitSizeOnBe(0);
                    break;
                case 3:
                    node.setPushDownAggNoGrouping(TPushAggOp.COUNT);
                    node.setPushDownCountSlotIds(Collections.emptyList());
                    break;
                default:
                    break;
            }
            String path = mode == 4 ? "s3://bucket/file.parquet.gz" : "s3://bucket/file.parquet";
            FileSplit original = new FileSplit(LocationPath.of(path),
                    0, 400 * MB, 400 * MB, 17, null, Collections.emptyList());
            List<Split> splits = node.splitForBackendParallelism(List.of(original), 2);
            Assertions.assertEquals(1, splits.size());
            Assertions.assertSame(original, splits.get(0));
        }
    }

    @Test
    public void nonpositiveTargetsKeepLegacyFePlanning() {
        SessionVariable sv = new SessionVariable();
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);
        for (long value : new long[] {0, -1}) {
            sv.setFileSplitSizeOnFe(value);
            Assertions.assertEquals(16 * MB,
                    node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_PARQUET, true));
            sv.setFileSplitSizeOnFe(512 * MB);
            sv.setFileSplitSizeOnBe(value);
            Assertions.assertEquals(16 * MB,
                    node.selectFeSplitSizeForBe(16 * MB, TFileFormatType.FORMAT_ORC, true));
            sv.setFileSplitSizeOnBe(64 * MB);
        }
    }

    @Test
    public void testApplyMaxFileSplitNumLimitRaisesTargetSize() {
        SessionVariable sv = new SessionVariable();
        sv.setMaxFileSplitNum(100);
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);
        long target = node.applyMaxFileSplitNumLimit(32 * MB, 10_000L * MB);
        Assertions.assertEquals(100 * MB, target);
    }

    @Test
    public void testApplyMaxFileSplitNumLimitKeepsTargetSizeWhenSmall() {
        SessionVariable sv = new SessionVariable();
        sv.setMaxFileSplitNum(100);
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);
        long target = node.applyMaxFileSplitNumLimit(32 * MB, 500L * MB);
        Assertions.assertEquals(32 * MB, target);
    }

    @Test
    public void testApplyMaxFileSplitNumLimitDisabled() {
        SessionVariable sv = new SessionVariable();
        sv.setMaxFileSplitNum(0);
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);
        long target = node.applyMaxFileSplitNumLimit(32 * MB, 10_000L * MB);
        Assertions.assertEquals(32 * MB, target);
    }

    @Test
    public void testHiveParquetTimezoneOverridesDifferentSessionTimezoneInScanParams() throws Exception {
        ExternalTable hmsTable = Mockito.mock(ExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn("+08:00").when(hmsTable).getHiveParquetTimeZone();
        Mockito.doReturn(Collections.emptyList()).when(hmsTable).getBaseSchema(false);
        Mockito.doReturn(Collections.emptyList()).when(hmsTable).getFullSchema();
        SessionVariable sessionVariable = new SessionVariable();
        sessionVariable.setTimeZone("America/Los_Angeles");
        TestFileQueryScanNode node = new TestFileQueryScanNode(sessionVariable);
        node.setTargetTable(hmsTable);
        node.getTupleDescriptor().setTable(hmsTable);

        node.initSchemaParamsForTest();

        Assertions.assertEquals("+08:00", node.getFileScanRangeParams().getHiveParquetTimeZone());
        Assertions.assertNotEquals(sessionVariable.getTimeZone(),
                node.getFileScanRangeParams().getHiveParquetTimeZone());

        SessionVariable differentSessionVariable = new SessionVariable();
        differentSessionVariable.setTimeZone("Asia/Tokyo");
        TestFileQueryScanNode nodeWithDifferentSession = new TestFileQueryScanNode(differentSessionVariable);
        nodeWithDifferentSession.setTargetTable(hmsTable);
        nodeWithDifferentSession.getTupleDescriptor().setTable(hmsTable);
        nodeWithDifferentSession.initSchemaParamsForTest();

        Assertions.assertEquals(node.getFileScanRangeParams().getHiveParquetTimeZone(),
                nodeWithDifferentSession.getFileScanRangeParams().getHiveParquetTimeZone());
    }

    @Test
    public void testHiveParquetTimezoneIsNotSetForHmsIcebergTable() throws Exception {
        ExternalTable hmsTable = Mockito.mock(ExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn("").when(hmsTable).getHiveParquetTimeZone();
        Mockito.doReturn(Collections.emptyList()).when(hmsTable).getBaseSchema(false);
        Mockito.doReturn(Collections.emptyList()).when(hmsTable).getFullSchema();

        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.setTargetTable(hmsTable);
        node.getTupleDescriptor().setTable(hmsTable);
        node.initSchemaParamsForTest();

        Assertions.assertFalse(node.getFileScanRangeParams().isSetHiveParquetTimeZone());
        Assertions.assertEquals(1, node.getFileScanRangeParams().getParquetTimestampSemanticsVersion());
    }

    @Test
    public void testHiveParquetTimezoneIsSetForHmsHudiTable() throws Exception {
        ExternalTable hmsTable = Mockito.mock(ExternalTable.class, Mockito.CALLS_REAL_METHODS);
        Mockito.doReturn("Asia/Shanghai").when(hmsTable).getHiveParquetTimeZone();
        Mockito.doReturn(Collections.emptyList()).when(hmsTable).getBaseSchema(false);
        Mockito.doReturn(Collections.emptyList()).when(hmsTable).getFullSchema();

        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.setTargetTable(hmsTable);
        node.getTupleDescriptor().setTable(hmsTable);
        node.initSchemaParamsForTest();

        Assertions.assertEquals("Asia/Shanghai", node.getFileScanRangeParams().getHiveParquetTimeZone());
    }

    @Test
    public void testHiveParquetTimezoneComesFromTableValuedFunction() throws Exception {
        ExternalFileTableValuedFunction tvf = Mockito.mock(ExternalFileTableValuedFunction.class);
        tvf.fileFormatProperties = new ParquetFileFormatProperties();
        Mockito.when(tvf.getHiveParquetTimeZone()).thenReturn("Asia/Shanghai");
        FunctionGenTable functionGenTable = Mockito.mock(FunctionGenTable.class);
        Mockito.when(functionGenTable.getTvf()).thenReturn(tvf);
        Mockito.when(functionGenTable.getBaseSchema(false)).thenReturn(Collections.emptyList());
        Mockito.when(functionGenTable.getFullSchema()).thenReturn(Collections.emptyList());

        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.setTargetTable(functionGenTable);
        node.getTupleDescriptor().setTable(functionGenTable);
        node.initSchemaParamsForTest();

        Assertions.assertEquals("Asia/Shanghai", node.getFileScanRangeParams().getHiveParquetTimeZone());
    }

    @Test
    public void testHiveParquetTimezoneComesFromFileTableValuedFunctionDelegate() throws Exception {
        Map<String, String> properties = new HashMap<>();
        properties.put("uri", "s3://bucket/path/file.parquet");
        properties.put("s3.endpoint", "s3.us-east-1.amazonaws.com");
        properties.put("s3.region", "us-east-1");
        properties.put("s3.access_key", "access-key");
        properties.put("s3.secret_key", "secret-key");
        properties.put(FileFormatConstants.PROP_FORMAT, FileFormatConstants.FORMAT_PARQUET);
        properties.put(FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "Asia/Shanghai");

        boolean originalRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            FileTableValuedFunction tvf = new FileTableValuedFunction(properties);
            tvf.fileFormatProperties = new ParquetFileFormatProperties();
            FunctionGenTable functionGenTable = new FunctionGenTable(
                    -1, "file", TableIf.TableType.TABLE_VALUED_FUNCTION, Collections.emptyList(), tvf);

            TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
            node.setTargetTable(functionGenTable);
            node.getTupleDescriptor().setTable(functionGenTable);
            node.initSchemaParamsForTest();

            Assertions.assertEquals("Asia/Shanghai", node.getFileScanRangeParams().getHiveParquetTimeZone());
        } finally {
            FeConstants.runningUnitTest = originalRunningUnitTest;
        }
    }

    @Test
    public void testHiveParquetTimezoneIgnoresPluginDrivenQueryTableValuedFunction() throws Exception {
        PluginDrivenQueryTableValueFunction tvf = Mockito.mock(
                PluginDrivenQueryTableValueFunction.class, Mockito.CALLS_REAL_METHODS);
        FunctionGenTable functionGenTable = new FunctionGenTable(
                -1, "query", TableIf.TableType.TABLE_VALUED_FUNCTION, Collections.emptyList(), tvf);
        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.setTargetTable(functionGenTable);
        node.getTupleDescriptor().setTable(functionGenTable);

        node.initSchemaParamsForTest();

        Assertions.assertFalse(node.getFileScanRangeParams().isSetHiveParquetTimeZone());
        Assertions.assertEquals(1, node.getFileScanRangeParams().getParquetTimestampSemanticsVersion());
    }

    @Test
    public void testRowIdFetchRetainsCategoriesOfPrunedColumns() throws Exception {
        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable()) {
            @Override
            protected TColumnCategory classifyColumn(String name, List<String> partitionKeys) {
                if (name.equals("_file") || name.equals("_pos")) {
                    return TColumnCategory.SYNTHESIZED;
                }
                if (name.equals("generated_col")) {
                    return TColumnCategory.GENERATED;
                }
                return super.classifyColumn(name, partitionKeys);
            }
        };
        node.setTargetTable(table);
        TupleDescriptor desc = node.getTupleDescriptor();
        desc.setTable(table);
        SlotDescriptor sortSlot = new SlotDescriptor(new SlotId(1), desc.getId());
        sortSlot.setColumn(new Column("id", Type.INT));
        desc.addSlot(sortSlot);
        SlotDescriptor rowIdSlot = new SlotDescriptor(new SlotId(2), desc.getId());
        rowIdSlot.setColumn(new Column(Column.GLOBAL_ROWID_COL, Type.STRING));
        desc.addSlot(rowIdSlot);
        List<Column> fullSchema = Arrays.asList(sortSlot.getColumn(), new Column("_file", Type.STRING),
                new Column("_pos", Type.BIGINT), new Column("generated_col", Type.BIGINT));
        Mockito.when(table.getBaseSchema(false)).thenReturn(fullSchema);
        Mockito.when(table.getFullSchema()).thenReturn(fullSchema);

        node.initSchemaParamsForTest();
        UPDATE_REQUIRED_SLOTS_METHOD.invoke(node);

        TFileScanRangeParams params = node.getFileScanRangeParams();
        Assertions.assertEquals(2, params.getRequiredSlotsSize());
        Assertions.assertEquals(Arrays.asList(0), params.getColumnIdxs());
        Assertions.assertEquals(TColumnCategory.SYNTHESIZED, params.getColumnNameToCategory().get("_file"));
        Assertions.assertEquals(TColumnCategory.SYNTHESIZED, params.getColumnNameToCategory().get("_pos"));
        Assertions.assertEquals(TColumnCategory.GENERATED, params.getColumnNameToCategory().get("generated_col"));
        Assertions.assertFalse(params.getColumnNameToCategory().containsKey("id"));
    }

    @Test
    public void testUpdateRequiredSlotsPreservesInlineDefaultValueExpr() throws Exception {
        SessionVariable sv = new SessionVariable();
        TestFileQueryScanNode node = new TestFileQueryScanNode(sv);
        node.setTargetTable(table);

        TupleDescriptor desc = node.getTupleDescriptor();
        desc.setTable(table);
        SlotDescriptor slot = new SlotDescriptor(new SlotId(1), desc.getId());
        slot.setColumn(new Column("c1", Type.INT));
        desc.addSlot(slot);
        Mockito.when(table.getFullSchema()).thenReturn(Arrays.asList(slot.getColumn()));

        TExpr defaultExpr = new TExpr();
        defaultExpr.setNodes(Collections.emptyList());
        TFileScanSlotInfo slotInfo = new TFileScanSlotInfo();
        slotInfo.setSlotId(slot.getId().asInt());
        slotInfo.setCategory(TColumnCategory.REGULAR);
        slotInfo.setIsFileSlot(true);
        slotInfo.setDefaultValueExpr(defaultExpr);

        TFileScanRangeParams params = new TFileScanRangeParams();
        params.setRequiredSlots(Arrays.asList(slotInfo));
        node.params = params;

        UPDATE_REQUIRED_SLOTS_METHOD.invoke(node);

        TFileScanSlotInfo updatedSlotInfo = node.params.getRequiredSlots().get(0);
        Assertions.assertSame(slotInfo, updatedSlotInfo);
        Assertions.assertTrue(updatedSlotInfo.isSetDefaultValueExpr());
        Assertions.assertSame(defaultExpr, updatedSlotInfo.getDefaultValueExpr());
    }

    @Test
    public void testConnectorCanKeepColumnDefaultWriteOnly() throws Exception {
        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.setTargetTable(table);
        node.setApplyColumnDefaultsOnRead(false);

        Column column = new Column("added_later", Type.INT, false, null, true, "7", "");
        TupleDescriptor desc = node.getTupleDescriptor();
        desc.setTable(table);
        SlotDescriptor slot = new SlotDescriptor(new SlotId(1), desc.getId());
        slot.setColumn(column);
        desc.addSlot(slot);
        Mockito.when(table.getBaseSchema(false)).thenReturn(Collections.singletonList(column));
        Mockito.when(table.getFullSchema()).thenReturn(Collections.singletonList(column));

        node.initSchemaParamsForTest();

        TExpr missingColumnExpr = node.getFileScanRangeParams()
                .getRequiredSlots().get(0).getDefaultValueExpr();
        Assertions.assertEquals(TExprNodeType.NULL_LITERAL,
                missingColumnExpr.getNodes().get(0).getNodeType());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDefaultExpressionTranslationDoesNotCreateSession(boolean applyDefaults) throws Exception {
        ConnectContext previous = ConnectContext.get();
        ConnectContext.remove();
        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable());
        node.setTargetTable(table);
        node.setApplyColumnDefaultsOnRead(applyDefaults);
        Column column = new Column("added_later", Type.INT, false, null, true, "7", "");
        TupleDescriptor desc = node.getTupleDescriptor();
        desc.setTable(table);
        SlotDescriptor slot = new SlotDescriptor(new SlotId(1), desc.getId());
        slot.setColumn(column);
        desc.addSlot(slot);
        Mockito.when(table.getBaseSchema(false)).thenReturn(Collections.singletonList(column));
        Mockito.when(table.getFullSchema()).thenReturn(Collections.singletonList(column));
        try (MockedConstruction<ConnectContext> contexts = Mockito.mockConstruction(ConnectContext.class)) {
            node.initSchemaParamsForTest();
            TExpr expression = node.getFileScanRangeParams().getRequiredSlots().get(0).getDefaultValueExpr();
            Assertions.assertEquals(applyDefaults ? TExprNodeType.INT_LITERAL : TExprNodeType.NULL_LITERAL,
                    expression.getNodes().get(0).getNodeType());
            if (applyDefaults) {
                Assertions.assertEquals(7, expression.getNodes().get(0).getIntLiteral().getValue());
            }
            Assertions.assertTrue(contexts.constructed().isEmpty());
            Assertions.assertNull(ConnectContext.get());
        } finally {
            if (previous != null) {
                previous.setThreadLocalInfo();
            }
        }
    }

}
