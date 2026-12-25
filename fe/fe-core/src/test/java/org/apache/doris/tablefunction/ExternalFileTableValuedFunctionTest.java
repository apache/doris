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

package org.apache.doris.tablefunction;

import org.apache.doris.analysis.BrokerDesc;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.PrimitiveType;
import org.apache.doris.catalog.Resource;
import org.apache.doris.catalog.ResourceMgr;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.Pair;
import org.apache.doris.common.util.FileFormatConstants;
import org.apache.doris.common.util.FileFormatUtils;
import org.apache.doris.filesystem.FileEntry;
import org.apache.doris.filesystem.FileSystem;
import org.apache.doris.filesystem.GlobListing;
import org.apache.doris.filesystem.Location;
import org.apache.doris.fs.FileSystemFactory;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.exceptions.NotSupportedException;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.DescribeCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.proto.InternalService.PFetchTableSchemaResult;
import org.apache.doris.proto.Types.PScalarType;
import org.apache.doris.proto.Types.PStructField;
import org.apache.doris.proto.Types.PTypeNode;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.qe.ShowResultSet;
import org.apache.doris.thrift.TBrokerFileStatus;
import org.apache.doris.thrift.TFileType;
import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TTypeNodeType;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class ExternalFileTableValuedFunctionTest {
    @Test
    public void testResourceUsageCheckedBeforeLoadingProperties() throws Exception {
        String resourceName = "external_source";
        Map<String, String> properties = Map.of("resource", resourceName);
        Env env = Mockito.mock(Env.class);
        ResourceMgr resourceMgr = Mockito.mock(ResourceMgr.class);
        Resource resource = Mockito.mock(Resource.class);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(env.getResourceMgr()).thenReturn(resourceMgr);
        Mockito.when(access.checkResourcePriv(ctx, resourceName, PrivPredicate.USAGE)).thenReturn(false, true, false);
        Mockito.when(resourceMgr.getResource(resourceName)).thenReturn(resource);
        Mockito.when(resource.getCopiedProperties()).thenReturn(new HashMap<>(Map.of("format", "parquet")));

        try (MockedStatic<Env> envMock = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contextMock = Mockito.mockStatic(ConnectContext.class)) {
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            contextMock.when(ConnectContext::get).thenReturn(ctx);
            String deniedMessage = ErrorCode.ERR_RESOURCE_ACCESS_DENIED_ERROR.formatErrorMsg(
                    PrivPredicate.USAGE.getPrivs().toString(), resourceName);
            org.apache.doris.nereids.exceptions.AnalysisException denied = Assertions.assertThrows(
                    org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> new ListingTvf(null).parseCommonProperties(properties));
            Assertions.assertEquals(deniedMessage, denied.getMessage());
            Mockito.verifyNoInteractions(resourceMgr, resource);

            ListingTvf tvf = new ListingTvf(null);
            tvf.parseCommonProperties(properties);
            Assertions.assertEquals(Optional.of(resourceName), tvf.resourceName);
            Mockito.verify(resourceMgr).getResource(resourceName);
            Mockito.verify(resource).getCopiedProperties();

            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> tvf.checkAuth(ctx));
        }
    }

    @Test
    public void testResourceUsageFollowsViewPrivilegeBoundary() throws Exception {
        Map<String, String> properties = Map.of("resource", "view_source");
        Env env = Mockito.mock(Env.class);
        ResourceMgr resourceMgr = Mockito.mock(ResourceMgr.class);
        Resource resource = Mockito.mock(Resource.class);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        StatementContext statement = new StatementContext(0);
        statement.enterExternalView("invoker_view");
        Mockito.when(ctx.getStatementContext()).thenReturn(statement);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(env.getResourceMgr()).thenReturn(resourceMgr);
        Mockito.when(resourceMgr.getResource("view_source")).thenReturn(resource);
        Mockito.when(resource.getCopiedProperties()).thenReturn(new HashMap<>(Map.of("format", "parquet")));

        try (MockedStatic<Env> envMock = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contextMock = Mockito.mockStatic(ConnectContext.class)) {
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            contextMock.when(ConnectContext::get).thenReturn(ctx);
            boolean previous = statement.exchangeViewPrivilegeBoundary(true);
            try {
                new ListingTvf(null).parseCommonProperties(properties);
            } finally {
                statement.exchangeViewPrivilegeBoundary(previous);
            }
            Mockito.verifyNoInteractions(access);
            Mockito.verify(resource).getCopiedProperties();

            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> new ListingTvf(null).parseCommonProperties(properties));
            Mockito.verifyNoMoreInteractions(resource);
        }
    }

    @Test
    public void testDescribeResourceAuthorizationIsDeferredUntilExecution() {
        Env env = Mockito.mock(Env.class);
        AccessControllerManager access = Mockito.mock(AccessControllerManager.class);
        ResourceMgr resourceMgr = Mockito.mock(ResourceMgr.class);
        ConnectContext ctx = new ConnectContext();
        ctx.getSessionVariable().setEnableSqlCache(false);
        Mockito.when(env.getAccessManager()).thenReturn(access);
        Mockito.when(env.getResourceMgr()).thenReturn(resourceMgr);

        try (MockedStatic<Env> envMock = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> contextMock = Mockito.mockStatic(ConnectContext.class)) {
            envMock.when(Env::getCurrentEnv).thenReturn(env);
            contextMock.when(ConnectContext::get).thenReturn(ctx);
            List<Pair<LogicalPlan, StatementContext>> statements = new NereidsParser()
                    .parseMultiple("SELECT 1; DESC FUNCTION S3(\"resource\" = \"external_source\")");
            Assertions.assertEquals(2, statements.size());
            DescribeCommand describe = Assertions.assertInstanceOf(DescribeCommand.class, statements.get(1).first);
            Mockito.verifyNoInteractions(access, resourceMgr);

            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> describe.doRun(ctx, null));
            Mockito.verify(access).checkResourcePriv(ctx, "external_source", PrivPredicate.USAGE);
            Mockito.verifyNoInteractions(resourceMgr);
        }
    }

    @Test
    public void testRepeatedDescribeReturnsOnlyTheCurrentSchema() throws Exception {
        DescribeCommand describe = new DescribeCommand(S3TableValuedFunction.NAME, null, Map.of());
        ConnectContext ctx = new ConnectContext();
        try (MockedConstruction<S3TableValuedFunction> ignored = Mockito.mockConstruction(S3TableValuedFunction.class,
                (tvf, construction) -> {
                    Mockito.when(tvf.getTableName()).thenReturn(S3TableValuedFunction.NAME);
                    Mockito.when(tvf.getTableColumns()).thenReturn(List.of(
                            new Column("col_" + construction.getCount(), PrimitiveType.INT)));
                })) {
            ShowResultSet first = describe.doRun(ctx, null);
            ShowResultSet second = describe.doRun(ctx, null);
            Assertions.assertEquals(List.of("col_1"), Lists.transform(first.getResultRows(), row -> row.get(0)));
            Assertions.assertEquals(List.of("col_2"), Lists.transform(second.getResultRows(), row -> row.get(0)));
        }
    }

    @Test
    public void testNamedResourceRequiresConnectionContext() {
        try (MockedStatic<ConnectContext> contextMock = Mockito.mockStatic(ConnectContext.class);
                MockedStatic<Env> envMock = Mockito.mockStatic(Env.class)) {
            contextMock.when(ConnectContext::get).thenReturn(null);
            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> new ListingTvf(null).parseCommonProperties(Map.of("resource", "external_source")));
            envMock.verifyNoInteractions();
        }
    }

    @Test
    public void emptyAvroSchemaKeepsACountCarrierWithoutReplacingPathColumns() throws Exception {
        Method fill = ExternalFileTableValuedFunction.class.getDeclaredMethod(
                "fillColumns", PFetchTableSchemaResult.class);
        fill.setAccessible(true);
        for (boolean withPath : new boolean[] {false, true}) {
            ListingTvf tvf = new ListingTvf(null);
            tvf.parseCommonProperties(withPath ? Map.of("format", "avro", "path_partition_keys", "part")
                    : Map.of("format", "avro"));
            tvf.columns = new ArrayList<>();
            fill.invoke(tvf, PFetchTableSchemaResult.newBuilder().setColumnNums(0).build());
            Assertions.assertEquals(1, tvf.columns.size());
            Assertions.assertEquals(withPath ? "part" : "__dummy_col", tvf.columns.get(0).getName());
            if (!withPath) {
                Assertions.assertTrue(tvf.columns.get(0).isAllowNull());
            }
        }
    }

    @Test
    public void testListedFilesCarryTheirModificationTime() throws Exception {
        // BE keys cached blocks of an external file by path and modification time. Listing files
        // without their mtime ships every TVF range as mtime 0, so an object overwritten in place
        // would keep serving the blocks cached from its old content.
        FileSystem fs = Mockito.mock(FileSystem.class);
        Mockito.when(fs.globListWithLimit(Mockito.any(Location.class), Mockito.anyString(),
                        Mockito.anyLong(), Mockito.anyLong()))
                .thenReturn(new GlobListing(Arrays.asList(
                        new FileEntry(Location.of("s3://bucket/dir/a.csv"), 10L, false, 1_700_000_000_123L, null),
                        new FileEntry(Location.of("s3://bucket/dir/b.csv"), 20L, false, 1_700_000_000_456L, null)),
                        "bucket", "dir/", "dir/b.csv"));
        BrokerDesc brokerDesc = Mockito.mock(BrokerDesc.class);
        ListingTvf tvf = new ListingTvf(brokerDesc);
        try (MockedStatic<FileSystemFactory> factory = Mockito.mockStatic(FileSystemFactory.class)) {
            factory.when(() -> FileSystemFactory.getFileSystem(brokerDesc)).thenReturn(fs);
            tvf.parseFile();
        }

        List<TBrokerFileStatus> statuses = tvf.getFileStatuses();
        Assertions.assertEquals(2, statuses.size());
        Assertions.assertEquals(1_700_000_000_123L, statuses.get(0).getModificationTime());
        Assertions.assertEquals(1_700_000_000_456L, statuses.get(1).getModificationTime());
    }

    private static final class ListingTvf extends ExternalFileTableValuedFunction {
        private final BrokerDesc brokerDesc;

        private ListingTvf(BrokerDesc brokerDesc) {
            this.brokerDesc = brokerDesc;
        }

        @Override
        public TFileType getTFileType() {
            return TFileType.FILE_S3;
        }

        @Override
        public String getFilePath() {
            return "s3://bucket/dir/*.csv";
        }

        @Override
        public BrokerDesc getBrokerDesc() {
            return brokerDesc;
        }

        @Override
        public String getTableName() {
            return "ListingTvf";
        }
    }

    @Test
    public void testFileSchemaPreservesNestedFieldSpelling() throws Exception {
        ExternalFileTableValuedFunction tvf = Mockito.mock(
                ExternalFileTableValuedFunction.class, Mockito.CALLS_REAL_METHODS);
        PTypeNode structNode = PTypeNode.newBuilder()
                .setType(TTypeNodeType.STRUCT.getValue())
                .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.STRUCT.getValue()))
                .addStructFields(PStructField.newBuilder()
                        .setName("CaseSensitive")
                        .setComment("mixed-case child")
                        .setContainsNull(true))
                .build();
        PTypeNode intNode = PTypeNode.newBuilder()
                .setType(TTypeNodeType.SCALAR.getValue())
                .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.INT.getValue()))
                .build();

        Method getColumnType = ExternalFileTableValuedFunction.class
                .getDeclaredMethod("getColumnType", List.class, int.class);
        getColumnType.setAccessible(true);
        @SuppressWarnings("unchecked")
        Pair<Type, Integer> parsed = (Pair<Type, Integer>) getColumnType.invoke(
                tvf, Arrays.asList(structNode, intNode), 0);

        StructField field = ((StructType) parsed.key()).getFields().get(0);
        Assertions.assertEquals("casesensitive", field.getName());
        Assertions.assertEquals("CaseSensitive", field.getOriginalName());
        Assertions.assertEquals("mixed-case child", field.getComment());
        Assertions.assertTrue(field.getContainsNull());
    }

    @Test
    public void testFileSchemaRejectsSpatialTypesAtEveryDepth() throws Exception {
        ExternalFileTableValuedFunction tvf = Mockito.mock(
                ExternalFileTableValuedFunction.class, Mockito.CALLS_REAL_METHODS);
        Method getColumnType = ExternalFileTableValuedFunction.class
                .getDeclaredMethod("getColumnType", List.class, int.class);
        getColumnType.setAccessible(true);
        for (TPrimitiveType spatial : Arrays.asList(TPrimitiveType.GEOMETRY, TPrimitiveType.GEOGRAPHY)) {
            PTypeNode leaf = PTypeNode.newBuilder().setType(TTypeNodeType.SCALAR.getValue())
                    .setScalarType(PScalarType.newBuilder().setType(spatial.getValue())
                            .setSpatialCrs("EPSG:4326").setSpatialAlgorithm("karney")).build();
            PTypeNode array = PTypeNode.newBuilder().setType(TTypeNodeType.ARRAY.getValue())
                    .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.ARRAY.getValue())).build();
            PTypeNode map = PTypeNode.newBuilder().setType(TTypeNodeType.MAP.getValue())
                    .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.MAP.getValue())).build();
            PTypeNode key = PTypeNode.newBuilder().setType(TTypeNodeType.SCALAR.getValue())
                    .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.STRING.getValue())).build();
            PTypeNode struct = PTypeNode.newBuilder().setType(TTypeNodeType.STRUCT.getValue())
                    .setScalarType(PScalarType.newBuilder().setType(TPrimitiveType.STRUCT.getValue()))
                    .addStructFields(PStructField.newBuilder().setName("shape")).build();
            for (List<PTypeNode> nodes : Arrays.asList(Arrays.asList(leaf), Arrays.asList(array, leaf),
                    Arrays.asList(map, key, leaf), Arrays.asList(struct, leaf))) {
                InvocationTargetException failure = Assertions.assertThrows(InvocationTargetException.class,
                        () -> getColumnType.invoke(tvf, nodes, 0));
                Assertions.assertInstanceOf(NotSupportedException.class, failure.getCause());
                Assertions.assertTrue(failure.getCause().getMessage().contains(
                        "Spatial Parquet columns are only supported through an Iceberg catalog"));
            }
        }
    }

    @Test
    public void testHiveParquetTimeZoneIsCanonicalizedAndRemovedFromStorageProperties()
            throws AnalysisException {
        ExternalFileTableValuedFunction tvf = Mockito.mock(
                ExternalFileTableValuedFunction.class, Mockito.CALLS_REAL_METHODS);
        Map<String, String> properties = Maps.newHashMap();
        properties.put(FileFormatConstants.PROP_FORMAT, FileFormatConstants.FORMAT_PARQUET);
        properties.put(FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "8:00");

        Map<String, String> storageProperties = tvf.parseCommonProperties(properties);

        Assertions.assertEquals("+08:00", tvf.getHiveParquetTimeZone());
        Assertions.assertFalse(storageProperties.containsKey(FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE));
    }

    @Test
    public void testHiveParquetTimeZoneRejectsAmbiguousShortAlias() {
        ExternalFileTableValuedFunction tvf = Mockito.mock(
                ExternalFileTableValuedFunction.class, Mockito.CALLS_REAL_METHODS);
        Map<String, String> properties = Maps.newHashMap();
        properties.put(FileFormatConstants.PROP_FORMAT, FileFormatConstants.FORMAT_PARQUET);
        properties.put(FileFormatConstants.PROP_HIVE_PARQUET_TIME_ZONE, "CST");

        AnalysisException exception = Assertions.assertThrows(
                AnalysisException.class, () -> tvf.parseCommonProperties(properties));

        Assertions.assertTrue(exception.getMessage().contains("short timezone aliases are not supported"));
    }

    @ParameterizedTest
    @CsvSource({
            "viewfs:///, viewfs:///data/file.csv, org.apache.hadoop.hdfs.DistributedFileSystem",
            "hdfs://warehouse, hdfs://warehouse/data/file.csv, org.apache.hadoop.fs.viewfs.ViewFileSystemOverloadScheme",
            "hdfs://warehouse, hdfs://warehouse/data/file.csv, org.apache.hadoop.hdfs.ViewDistributedFileSystem"
    })
    public void testHdfsResourceViewFsMountTable(String defaultFs, String path, String implementation)
            throws AnalysisException {
        String selector = "fs.viewfs.mounttable.default.name.key";
        String mount = "fs.viewfs.mounttable.warehouse.link./data";
        String targetImpl = "fs.viewfs.overload.scheme.target.hdfs.impl";
        String resourceName = "viewfs_resource";
        Map<String, String> resource = Map.of("fs.defaultFS", defaultFs, selector, "warehouse",
                "fs.hdfs.impl", implementation, targetImpl, "org.apache.hadoop.hdfs.DistributedFileSystem",
                "fs.viewfs.mount.links.as.symlinks", "false", mount, "hdfs://nn/warehouse");
        Env env = Mockito.mock(Env.class, Mockito.RETURNS_DEEP_STUBS);
        ConnectContext context = Mockito.mock(ConnectContext.class);
        Mockito.when(context.getSessionVariable()).thenReturn(new SessionVariable());
        Mockito.when(env.getResourceMgr().getResource(resourceName).getCopiedProperties())
                .thenReturn(Maps.newHashMap(resource));

        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try (MockedStatic<Env> mockedEnv = Mockito.mockStatic(Env.class);
                MockedStatic<ConnectContext> mockedContext = Mockito.mockStatic(ConnectContext.class)) {
            mockedEnv.when(Env::getCurrentEnv).thenReturn(env);
            mockedContext.when(ConnectContext::get).thenReturn(context);
            StatementContext statement = new StatementContext(0);
            Mockito.when(context.getStatementContext()).thenReturn(statement);
            boolean previous = statement.exchangeViewPrivilegeBoundary(true);
            HdfsTableValuedFunction tvf;
            try {
                tvf = new HdfsTableValuedFunction(Map.of(
                        "resource", resourceName, "uri", path, "format", "csv", selector, "other_table"));
            } finally {
                statement.exchangeViewPrivilegeBoundary(previous);
            }

            Assertions.assertEquals(path, tvf.getFilePath());
            Assertions.assertEquals(implementation, tvf.getBackendConnectProperties().get("fs.hdfs.impl"));
            Assertions.assertEquals("org.apache.hadoop.hdfs.DistributedFileSystem",
                    tvf.getBackendConnectProperties().get(targetImpl));
            Assertions.assertEquals("false", tvf.getBackendConnectProperties().get("fs.viewfs.mount.links.as.symlinks"));
            Assertions.assertEquals("warehouse", tvf.getBackendConnectProperties().get(selector));
            Assertions.assertEquals("hdfs://nn/warehouse", tvf.getBackendConnectProperties().get(mount));
            // Direct access outside the view still requires USAGE.
            Assertions.assertThrows(org.apache.doris.nereids.exceptions.AnalysisException.class,
                    () -> tvf.checkAuth(context));
            Mockito.verify(env.getAccessManager()).checkResourcePriv(context, resourceName, PrivPredicate.USAGE);
        } finally {
            FeConstants.runningUnitTest = previousRunningUnitTest;
        }
    }

    @Test
    public void testGcpNativeCredentialForS3Tvf() throws AnalysisException {
        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            Map<String, String> properties = Maps.newHashMap();
            properties.put("uri", "gs://tvf-bucket/path/file.parquet");
            properties.put("format", "parquet");
            properties.put("provider", "GCP");
            properties.put("gs.endpoint", "https://storage.googleapis.com");
            properties.put("gs.credential_provider_type", "COMPUTE_ENGINE");
            properties.put("gs.impersonation_service_account",
                    "target@my-project.iam.gserviceaccount.com");

            S3TableValuedFunction tvf = new S3TableValuedFunction(properties);
            Assertions.assertEquals("s3://tvf-bucket/path/file.parquet", tvf.getFilePath());
            Assertions.assertEquals("us-east1", tvf.getBackendConnectProperties().get("AWS_REGION"));
            Assertions.assertEquals("GCP", tvf.getBackendConnectProperties().get("provider"));
            Assertions.assertEquals("COMPUTE_ENGINE", tvf.getBackendConnectProperties()
                    .get("gs.credential_provider_type"));
            Assertions.assertEquals("target@my-project.iam.gserviceaccount.com",
                    tvf.getBackendConnectProperties().get("gs.impersonation_service_account"));
        } finally {
            FeConstants.runningUnitTest = previousRunningUnitTest;
        }
    }

    @Test
    public void testGcpNativeCredentialValidationHappensBeforeTvfAccess() {
        boolean previousRunningUnitTest = FeConstants.runningUnitTest;
        FeConstants.runningUnitTest = true;
        try {
            Map<String, String> properties = Maps.newHashMap();
            properties.put("uri", "gs://tvf-bucket/path/file.parquet");
            properties.put("format", "parquet");
            properties.put("provider", "GCP");
            properties.put("gs.credential_provider_type", "DEFAULT");
            properties.put("s3.session_token", "session-token");

            IllegalArgumentException exception = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new S3TableValuedFunction(properties));
            Assertions.assertTrue(exception.getMessage().contains("session token"));
        } finally {
            FeConstants.runningUnitTest = previousRunningUnitTest;
        }
    }

    @Test
    public void testCsvSchemaUuid() throws Exception {
        List<Column> columns = Lists.newArrayList();
        FileFormatUtils.parseCsvSchema(columns, "id:int;u: UUID ;v:uuid");
        Assertions.assertEquals(3, columns.size());
        Assertions.assertEquals(Type.UUID, columns.get(1).getType());
        Assertions.assertEquals(Type.UUID, columns.get(2).getType());
        Assertions.assertTrue(columns.get(1).isAllowNull());
        Assertions.assertEquals("u", columns.get(1).getName());

        AnalysisException exception = Assertions.assertThrows(AnalysisException.class,
                () -> FileFormatUtils.parseCsvSchema(Lists.newArrayList(), "u:uuid(16)"));
        Assertions.assertTrue(exception.getMessage().contains("unsupported column type: uuid(16)"));
    }

    @Test
    public void testCsvSchemaParse() {
        Config.enable_date_conversion = true;
        Map<String, String> properties = Maps.newHashMap();
        properties.put(FileFormatConstants.PROP_CSV_SCHEMA,
                "k1:int;k2:bigint;k3:float;k4:double;k5:smallint;k6:tinyint;k7:bool;"
                        + "k8:char(10);k9:varchar(20);k10:date;k11:datetime;k12:decimal(10,2)");
        List<Column> csvSchema = Lists.newArrayList();
        try {
            FileFormatUtils.parseCsvSchema(csvSchema, properties.get(FileFormatConstants.PROP_CSV_SCHEMA));
            Assertions.fail();
        } catch (AnalysisException e) {
            e.printStackTrace();
            Assertions.assertTrue(e.getMessage().contains("unsupported column type: bool"));
        }

        csvSchema.clear();
        properties.put(FileFormatConstants.PROP_CSV_SCHEMA,
                "k1:int;k2:bigint;k3:float;k4:double;k5:smallint;k6:tinyint;k7:boolean;"
                        + "k8:string;k9:date;k10:datetime;k11:decimal(10, 2);k12:decimal( 38,10); k13:datetime(5)");
        try {
            FileFormatUtils.parseCsvSchema(csvSchema, properties.get(FileFormatConstants.PROP_CSV_SCHEMA));
            Assertions.assertEquals(13, csvSchema.size());
            Column decimalCol = csvSchema.get(10);
            Assertions.assertEquals(10, decimalCol.getPrecision());
            Assertions.assertEquals(2, decimalCol.getScale());
            decimalCol = csvSchema.get(11);
            Assertions.assertEquals(38, decimalCol.getPrecision());
            Assertions.assertEquals(10, decimalCol.getScale());
            Column datetimeCol = csvSchema.get(12);
            Assertions.assertEquals(5, datetimeCol.getScale());

            for (int i = 0; i < csvSchema.size(); i++) {
                Column col = csvSchema.get(i);
                switch (col.getName()) {
                    case "k1":
                        Assertions.assertEquals(PrimitiveType.INT, col.getType().getPrimitiveType());
                        break;
                    case "k2":
                        Assertions.assertEquals(PrimitiveType.BIGINT, col.getType().getPrimitiveType());
                        break;
                    case "k3":
                        Assertions.assertEquals(PrimitiveType.FLOAT, col.getType().getPrimitiveType());
                        break;
                    case "k4":
                        Assertions.assertEquals(PrimitiveType.DOUBLE, col.getType().getPrimitiveType());
                        break;
                    case "k5":
                        Assertions.assertEquals(PrimitiveType.SMALLINT, col.getType().getPrimitiveType());
                        break;
                    case "k6":
                        Assertions.assertEquals(PrimitiveType.TINYINT, col.getType().getPrimitiveType());
                        break;
                    case "k7":
                        Assertions.assertEquals(PrimitiveType.BOOLEAN, col.getType().getPrimitiveType());
                        break;
                    case "k8":
                        Assertions.assertEquals(PrimitiveType.STRING, col.getType().getPrimitiveType());
                        break;
                    case "k9":
                        Assertions.assertEquals(PrimitiveType.DATEV2, col.getType().getPrimitiveType());
                        break;
                    case "k10":
                        Assertions.assertEquals(PrimitiveType.DATETIMEV2, col.getType().getPrimitiveType());
                        break;
                    case "k11":
                        Assertions.assertEquals(PrimitiveType.DECIMAL64, col.getType().getPrimitiveType());
                        break;
                    case "k12":
                        Assertions.assertEquals(PrimitiveType.DECIMAL128, col.getType().getPrimitiveType());
                        break;
                    case "k13":
                        Assertions.assertEquals(PrimitiveType.DATETIMEV2, col.getType().getPrimitiveType());
                        break;
                    default:
                        Assertions.fail("unknown column name: " + col.getName());
                }
            }
        } catch (AnalysisException e) {
            e.printStackTrace();
            Assertions.fail();
        }
    }

    @Test
    public void testLogicalTypeMappingCannotBeDisabled() throws AnalysisException {
        for (String legacyFlag : Arrays.asList(null, "false", "true")) {
            ExternalFileTableValuedFunction tvf = Mockito.mock(
                    ExternalFileTableValuedFunction.class, Mockito.CALLS_REAL_METHODS);
            Map<String, String> properties = Maps.newHashMap();
            properties.put(FileFormatConstants.PROP_FORMAT, FileFormatConstants.FORMAT_PARQUET);
            if (legacyFlag != null) {
                properties.put(FileFormatConstants.PROP_ENABLE_MAPPING_TIMESTAMP_TZ, legacyFlag);
                properties.put(FileFormatConstants.PROP_ENABLE_MAPPING_VARBINARY, legacyFlag);
            }
            Map<String, String> storageProperties = tvf.parseCommonProperties(properties);
            Assertions.assertTrue(tvf.fileFormatProperties.enableMappingTimestampTz);
            Assertions.assertTrue(tvf.fileFormatProperties.enableMappingVarbinary);
            Assertions.assertFalse(storageProperties.containsKey(FileFormatConstants.PROP_ENABLE_MAPPING_VARBINARY));
            Assertions.assertFalse(storageProperties.containsKey(FileFormatConstants.PROP_ENABLE_MAPPING_TIMESTAMP_TZ));
        }
    }
}
