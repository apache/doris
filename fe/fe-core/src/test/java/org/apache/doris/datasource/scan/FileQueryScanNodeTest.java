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
import org.apache.doris.catalog.BrokerMgr;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FsBroker;
import org.apache.doris.catalog.FunctionGenTable;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.common.util.LocationPath;
import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.property.fileformat.ParquetFileFormatProperties;
import org.apache.doris.datasource.split.FileSplit;
import org.apache.doris.datasource.split.SplitAssignment;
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
import org.apache.doris.thrift.TScanRangeLocations;
import org.apache.doris.thrift.TTableFormatFileDesc;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TSerializer;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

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

        void stopSplitAssignment() {
            if (splitAssignment != null) {
                for (Long sourceId : splitAssignment.getSources()) {
                    Env.getCurrentEnv().getSplitSourceManager().removeSplitSource(sourceId);
                }
                splitAssignment.stop();
            }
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

    private static FileSplit newTestFileSplit(String uri, TFileType overrideLocationType) {
        FileSplit split = new FileSplit(LocationPath.of(uri), 0L, 4 * MB, 4 * MB, 0L, new String[0],
                Collections.emptyList());
        Deencapsulation.setField(split, "locationType", overrideLocationType);
        return split;
    }

    private static FsBroker newAliveBroker(String host, int port) {
        FsBroker broker = new FsBroker(host, port);
        broker.isAlive = true;
        return broker;
    }

    private static Backend newTestBackend(long id, String host, int bePort) {
        Backend backend = new Backend(id, host, 9050);
        backend.setBePort(bePort);
        return backend;
    }

    private static Method getSplitToScanRangeMethod() throws Exception {
        Method method = FileQueryScanNode.class.getDeclaredMethod("splitToScanRange",
                Backend.class, Map.class, Split.class, List.class, boolean.class);
        method.setAccessible(true);
        return method;
    }

    @Test
    public void testSplitToScanRangeBatchModeDoesNotMutateSharedParams() throws Exception {
        Method splitToScanRange = getSplitToScanRangeMethod();
        TestFileQueryScanNode node = new TestFileQueryScanNode(new SessionVariable()) {
            @Override
            public boolean isBatchMode() {
                return true;
            }
        };
        node.params = new TFileScanRangeParams();
        node.params.setFormatType(TFileFormatType.FORMAT_ORC);

        Map<String, String> locationProps = Map.of("fs.defaultFS", "hdfs://nn:8020", "broker.key", "broker.val");
        List<FileSplit> splits = Arrays.asList(
                newTestFileSplit("hdfs://nn:8020/path/a.orc", TFileType.FILE_HDFS),
                newTestFileSplit("s3://bucket/path/b.orc", TFileType.FILE_S3),
                newTestFileSplit("hdfs://nn:8020/path/c.orc", TFileType.FILE_BROKER));
        Backend backend = newTestBackend(1L, "127.0.0.1", 9060);

        BrokerMgr originalBrokerMgr = Env.getCurrentEnv().getBrokerMgr();
        BrokerMgr brokerMgr = Mockito.mock(BrokerMgr.class);
        Mockito.when(brokerMgr.getAllBrokers()).thenAnswer(inv -> new ArrayList<>(Arrays.asList(
                newAliveBroker("127.0.0.1", 8000),
                newAliveBroker("127.0.0.2", 8000))));

        ExecutorService pool = null;
        try {
            Deencapsulation.setField(Env.getCurrentEnv(), "brokerMgr", brokerMgr);
            pool = Executors.newFixedThreadPool(splits.size());
            CountDownLatch ready = new CountDownLatch(splits.size());
            CountDownLatch start = new CountDownLatch(1);
            List<Future<TScanRangeLocations>> futures = new ArrayList<>();
            for (FileSplit split : splits) {
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    Assertions.assertTrue(start.await(5, TimeUnit.SECONDS));
                    return (TScanRangeLocations) splitToScanRange.invoke(
                            node, backend, locationProps, split, Collections.emptyList(), true);
                }));
            }
            Assertions.assertTrue(ready.await(5, TimeUnit.SECONDS));
            start.countDown();
            for (Future<TScanRangeLocations> future : futures) {
                TScanRangeLocations locations = future.get(10, TimeUnit.SECONDS);
                Assertions.assertNotNull(locations);
                Assertions.assertEquals(1, locations.getScanRange().getExtScanRange().getFileScanRange()
                        .getRanges().size());
                Assertions.assertEquals(1, locations.getLocations().size());
                Assertions.assertEquals(1L, locations.getLocations().get(0).getBackendId());
            }
        } finally {
            if (pool != null) {
                pool.shutdownNow();
                pool.awaitTermination(5, TimeUnit.SECONDS);
            }
            Deencapsulation.setField(Env.getCurrentEnv(), "brokerMgr", originalBrokerMgr);
        }

        Assertions.assertFalse(node.params.isSetHdfsParams());
        Assertions.assertFalse(node.params.isSetFileType());
        Assertions.assertFalse(node.params.isSetProperties());
        Assertions.assertFalse(node.params.isSetBrokerAddresses());
        Mockito.verifyNoInteractions(brokerMgr);
    }

    @Test
    public void testSplitToScanRangeNonBatchModePopulatesSharedParams() throws Exception {
        Method splitToScanRange = getSplitToScanRangeMethod();
        Backend backend = newTestBackend(1L, "127.0.0.1", 9060);
        Map<String, String> hdfsProps = Map.of("fs.defaultFS", "hdfs://nn:8020");
        Map<String, String> s3Props = Map.of("s3.endpoint", "s3.us-east-1.amazonaws.com");

        TestFileQueryScanNode hdfsNode = new TestFileQueryScanNode(new SessionVariable());
        hdfsNode.params = new TFileScanRangeParams();
        hdfsNode.params.setFormatType(TFileFormatType.FORMAT_ORC);
        FileSplit hdfsSplit = newTestFileSplit("hdfs://nn:8020/path/data.orc", TFileType.FILE_HDFS);
        splitToScanRange.invoke(hdfsNode, backend, hdfsProps, hdfsSplit, Collections.emptyList(), true);
        Assertions.assertTrue(hdfsNode.params.isSetHdfsParams());
        Assertions.assertTrue(hdfsNode.params.isSetFileType());
        Assertions.assertEquals(TFileType.FILE_HDFS, hdfsNode.params.getFileType());

        TestFileQueryScanNode s3Node = new TestFileQueryScanNode(new SessionVariable());
        s3Node.params = new TFileScanRangeParams();
        s3Node.params.setFormatType(TFileFormatType.FORMAT_ORC);
        FileSplit s3Split = newTestFileSplit("s3://bucket/path/data.orc", TFileType.FILE_S3);
        splitToScanRange.invoke(s3Node, backend, s3Props, s3Split, Collections.emptyList(), true);
        Assertions.assertTrue(s3Node.params.isSetProperties());
        Assertions.assertEquals("s3.us-east-1.amazonaws.com",
                s3Node.params.getProperties().get("s3.endpoint"));
        Assertions.assertTrue(s3Node.params.isSetFileType());
        Assertions.assertEquals(TFileType.FILE_S3, s3Node.params.getFileType());

        Map<String, String> brokerProps = Map.of("fs.defaultFS", "hdfs://nn:8020", "broker.key", "broker.val");
        BrokerMgr originalBrokerMgr = Env.getCurrentEnv().getBrokerMgr();
        BrokerMgr brokerMgr = Mockito.mock(BrokerMgr.class);
        Mockito.when(brokerMgr.getAllBrokers()).thenAnswer(inv -> new ArrayList<>(Arrays.asList(
                newAliveBroker("127.0.0.1", 8000),
                newAliveBroker("127.0.0.2", 8000))));
        Deencapsulation.setField(Env.getCurrentEnv(), "brokerMgr", brokerMgr);
        try {
            TestFileQueryScanNode brokerNode = new TestFileQueryScanNode(new SessionVariable());
            brokerNode.params = new TFileScanRangeParams();
            brokerNode.params.setFormatType(TFileFormatType.FORMAT_ORC);
            FileSplit brokerSplit = newTestFileSplit("hdfs://nn:8020/path/data.orc", TFileType.FILE_BROKER);
            splitToScanRange.invoke(brokerNode, backend, brokerProps, brokerSplit, Collections.emptyList(), true);
            Assertions.assertTrue(brokerNode.params.isSetHdfsParams());
            Assertions.assertTrue(brokerNode.params.isSetProperties());
            Assertions.assertEquals("broker.val", brokerNode.params.getProperties().get("broker.key"));
            Assertions.assertTrue(brokerNode.params.isSetBrokerAddresses());
            Assertions.assertEquals(2, brokerNode.params.getBrokerAddresses().size());
            Assertions.assertTrue(brokerNode.params.isSetFileType());
            Assertions.assertEquals(TFileType.FILE_BROKER, brokerNode.params.getFileType());
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "brokerMgr", originalBrokerMgr);
        }
    }

    @Test
    public void testBatchModeCreateScanRangeLocationsPopulatesSharedParamsOnce() throws Exception {
        SessionVariable sv = new SessionVariable();
        sv.setEnableFileCache(false);
        Backend backend1 = newTestBackend(1L, "127.0.0.1", 9060);
        Backend backend2 = newTestBackend(2L, "127.0.0.2", 9060);
        List<Backend> backends = Arrays.asList(backend1, backend2);
        FederationBackendPolicy policy = Mockito.mock(FederationBackendPolicy.class);
        Mockito.when(policy.numBackends()).thenReturn(backends.size());
        Mockito.when(policy.getBackends()).thenReturn(backends);
        Mockito.when(policy.computeScanRangeAssignment(Mockito.anyList())).thenAnswer(invocation -> {
            List<Split> batch = invocation.getArgument(0);
            Multimap<Backend, Split> assigned = ArrayListMultimap.create();
            for (int i = 0; i < batch.size(); i++) {
                assigned.put(backends.get(i % backends.size()), batch.get(i));
            }
            return assigned;
        });

        BrokerMgr originalBrokerMgr = Env.getCurrentEnv().getBrokerMgr();
        BrokerMgr brokerMgr = Mockito.mock(BrokerMgr.class);
        Mockito.when(brokerMgr.getAllBrokers()).thenAnswer(inv -> new ArrayList<>(Arrays.asList(
                newAliveBroker("127.0.0.1", 8000),
                newAliveBroker("127.0.0.2", 8000))));
        ConnectContext previous = ConnectContext.get();
        List<Thread> producerThreads = new ArrayList<>();
        TestFileQueryScanNode node = null;
        try {
            Deencapsulation.setField(Env.getCurrentEnv(), "brokerMgr", brokerMgr);

            ConnectContext context = Mockito.mock(ConnectContext.class);
            Mockito.when(context.getSessionVariable()).thenReturn(sv);
            Mockito.when(context.getExecTimeoutS()).thenReturn(60);
            Mockito.doCallRealMethod().when(context).setThreadLocalInfo();
            context.setThreadLocalInfo();

            Map<String, String> locationProps = Map.of("fs.defaultFS", "hdfs://nn:8020", "broker.key", "broker.val");
            int producerCount = 2;
            int splitsPerProducer = 2;
            CountDownLatch producersReady = new CountDownLatch(producerCount);
            CountDownLatch producersStart = new CountDownLatch(1);
            CountDownLatch firstBatchDone = new CountDownLatch(1);
            AtomicReference<Throwable> producerError = new AtomicReference<>();

            node = new TestFileQueryScanNode(sv) {
                @Override
                public boolean isBatchMode() {
                    return true;
                }

                @Override
                protected Map<String, String> getLocationProperties() {
                    return locationProps;
                }

                @Override
                public int numApproximateSplits() {
                    return producerCount * splitsPerProducer;
                }

                @Override
                public void startSplit(int numBackends) {
                    SplitAssignment assignment = this.splitAssignment;
                    for (int p = 0; p < producerCount; p++) {
                        final int producerId = p;
                        Thread worker = new Thread(() -> {
                            try {
                                producersReady.countDown();
                                if (!producersStart.await(5, TimeUnit.SECONDS)) {
                                    throw new AssertionError("Timed out waiting for producersStart");
                                }
                                List<Split> batch = new ArrayList<>();
                                for (int i = 0; i < splitsPerProducer; i++) {
                                    batch.add(newTestFileSplit(
                                            "hdfs://nn:8020/path/p" + producerId + "_f" + i + ".orc",
                                            TFileType.FILE_BROKER));
                                }
                                assignment.addToQueue(batch);
                            } catch (Throwable t) {
                                producerError.compareAndSet(null, t);
                            } finally {
                                firstBatchDone.countDown();
                            }
                        }, "test-split-producer-" + p);
                        producerThreads.add(worker);
                        worker.start();
                    }
                    try {
                        Assertions.assertTrue(producersReady.await(5, TimeUnit.SECONDS));
                        producersStart.countDown();
                        Assertions.assertTrue(firstBatchDone.await(5, TimeUnit.SECONDS));
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        producerError.compareAndSet(null, e);
                    }
                }
            };
            Deencapsulation.setField(node, "backendPolicy", policy);
            node.getTupleDescriptor().setTable(table);
            node.params = new TFileScanRangeParams();

            node.createScanRangeLocations();
            for (Thread worker : producerThreads) {
                worker.join(10_000L);
                Assertions.assertFalse(worker.isAlive(), "Producer thread did not terminate");
            }
            Assertions.assertNull(producerError.get());

            Assertions.assertTrue(node.params.isSetHdfsParams());
            Assertions.assertTrue(node.params.isSetProperties());
            Assertions.assertEquals("broker.val", node.params.getProperties().get("broker.key"));
            Assertions.assertTrue(node.params.isSetFileType());
            Assertions.assertEquals(TFileType.FILE_BROKER, node.params.getFileType());
            Assertions.assertTrue(node.params.isSetBrokerAddresses());
            Assertions.assertEquals(2, node.params.getBrokerAddresses().size());
            Mockito.verify(brokerMgr, Mockito.times(1)).getAllBrokers();

            byte[] serialized = new TSerializer().serialize(node.params);
            TFileScanRangeParams decoded = new TFileScanRangeParams();
            new TDeserializer().deserialize(decoded, serialized);
            Assertions.assertEquals(2, decoded.getBrokerAddresses().size());
            Assertions.assertEquals(TFileType.FILE_BROKER, decoded.getFileType());
            Assertions.assertEquals("broker.val", decoded.getProperties().get("broker.key"));
        } finally {
            if (node != null) {
                node.stopSplitAssignment();
            }
            for (Thread worker : producerThreads) {
                worker.interrupt();
                worker.join(5_000L);
            }
            Deencapsulation.setField(Env.getCurrentEnv(), "brokerMgr", originalBrokerMgr);
            if (previous == null) {
                ConnectContext.remove();
            } else {
                previous.setThreadLocalInfo();
            }
        }
    }

}
