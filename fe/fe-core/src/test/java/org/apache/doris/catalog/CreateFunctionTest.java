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

package org.apache.doris.catalog;

import org.apache.doris.analysis.Expr;
import org.apache.doris.analysis.FunctionCallExpr;
import org.apache.doris.analysis.FunctionName;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.URI;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.commands.CreateDatabaseCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateFunctionCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.UnionNode;
import org.apache.doris.proto.FunctionService;
import org.apache.doris.proto.PFunctionServiceGrpc;
import org.apache.doris.proto.Types;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.thrift.TFunctionBinaryType;
import org.apache.doris.utframe.DorisAssert;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.collect.ImmutableList;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.jupiter.api.Assertions;

import java.io.File;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/*
 * Author: Chenmingyu
 * Date: Feb 16, 2020
 */

public class CreateFunctionTest {

    private static String runningDir = "fe/mocked/CreateFunctionTest/" + UUID.randomUUID().toString() + "/";
    private static ConnectContext connectContext;
    private static DorisAssert dorisAssert;

    @BeforeClass
    public static void setup() throws Exception {
        UtFrameUtils.createDorisCluster(runningDir);
        FeConstants.runningUnitTest = true;
        // create connect context
        connectContext = UtFrameUtils.createDefaultCtx();
        Env.getCurrentEnv().getWorkloadGroupMgr().createNormalWorkloadGroupForUT();
    }

    @AfterClass
    public static void teardown() {
        File file = new File("fe/mocked/CreateFunctionTest/");
        file.delete();
    }

    @Test
    public void testRpcUuidSignature() throws Exception {
        AtomicReference<FunctionService.PCheckFunctionRequest> received = new AtomicReference<>();
        Server server = ServerBuilder.forPort(0).addService(new PFunctionServiceGrpc.PFunctionServiceImplBase() {
            @Override
            public void checkFn(FunctionService.PCheckFunctionRequest request,
                    StreamObserver<FunctionService.PCheckFunctionResponse> observer) {
                received.set(request);
                observer.onNext(FunctionService.PCheckFunctionResponse.newBuilder()
                        .setStatus(Types.PStatus.newBuilder().setStatusCode(0)).build());
                observer.onCompleted();
            }
        }).build().start();
        try {
            ConnectContext ctx = UtFrameUtils.createDefaultCtx();
            createDatabase(ctx, "create database rpc_uuid_db");
            createFunction("create function rpc_uuid_db.uuid_echo(UUID) returns UUID properties("
                    + "'type'='RPC', 'symbol'='uuid_echo', 'file'='127.0.0.1:" + server.getPort() + "')", ctx);
            Assert.assertNotNull(received.get());
            Assert.assertEquals(Types.PGenericType.TypeId.UUID,
                    received.get().getFunction().getInputs(0).getId());
            Assert.assertEquals(Types.PGenericType.TypeId.UUID,
                    received.get().getFunction().getOutput().getId());
        } finally {
            server.shutdownNow();
        }
    }

    @Test
    public void test() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        // create database db1
        createDatabase(ctx, "create database db1;");

        createTable("create table db1.tbl1(k1 int, k2 bigint, k3 varchar(10), k4 char(5)) duplicate key(k1) "
                + "distributed by hash(k2) buckets 1 properties('replication_num' = '1');", ctx);

        dorisAssert = new DorisAssert(ctx);
        dorisAssert.useDatabase("db1");

        Database db = Env.getCurrentInternalCatalog().getDbNullable("db1");
        Assert.assertNotNull(db);

        // create alias function
        String createFuncStr
                = "create alias function db1.id_masking(bigint) with parameter(id) as concat(left(id,3),'****',right(id,4));";
        createFunction(createFuncStr, ctx);

        List<Function> functions = db.getFunctions();
        Assert.assertEquals(1, functions.size());

        String queryStr = "select db1.id_masking(13888888888);";
        ctx.getState().reset();
        StmtExecutor stmtExecutor = new StmtExecutor(ctx, queryStr);
        stmtExecutor.execute();
        Assert.assertNotEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
        Planner planner = stmtExecutor.planner();
        Assert.assertEquals(1, planner.getFragments().size());
        PlanFragment fragment = planner.getFragments().get(0);
        Assert.assertTrue(fragment.getPlanRoot() instanceof UnionNode);
        UnionNode unionNode = (UnionNode) fragment.getPlanRoot();
        List<List<Expr>> constExprLists = Deencapsulation.getField(unionNode, "materializedConstExprLists");
        Assert.assertEquals(1, constExprLists.size());
        Assert.assertEquals(1, constExprLists.get(0).size());
        Assert.assertTrue(constExprLists.get(0).get(0) instanceof StringLiteral);

        queryStr = "select db1.id_masking(k1) from db1.tbl1";
        Assert.assertTrue(containsIgnoreCase(dorisAssert.query(queryStr).explainQuery(),
                "concat(left(CAST(CAST(k1 as BIGINT) AS VARCHAR(65533)), 3), '****',"
                        + " right(CAST(CAST(k1 AS BIGINT) AS VARCHAR(65533)), 4))"));

        String pythonUdfSql = "create function db1.py_stable(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                + "'runtime_version'='3.10.2', 'volatility'='stable');";
        createFunction(pythonUdfSql, ctx);
        Assert.assertEquals(2, db.getFunctions().size());
        Function pythonFn = findFunction(db, "py_stable");
        Assert.assertEquals(FunctionVolatility.STABLE, pythonFn.getVolatility());
        String pythonFnSql = pythonFn.toSql(false);
        Assert.assertTrue(pythonFnSql.contains("\"RUNTIME_VERSION\"=\"3.10.2\""));
        Assert.assertTrue(pythonFnSql.contains("\"VOLATILITY\"=\"stable\""));

        String defaultVolatileSql = "create function db1.py_default(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2');";
        createFunction(defaultVolatileSql, ctx);
        Assert.assertEquals(FunctionVolatility.VOLATILE, findFunction(db, "py_default").getVolatility());
        Assert.assertEquals(3, findFunction(db, "py_default").getPoolSize());

        String defaultImmutableUdafSql = "create aggregate function db1.py_agg_default(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='Agg', 'runtime_version'='3.10.2');";
        createFunction(defaultImmutableUdafSql, ctx);
        Assert.assertEquals(FunctionVolatility.IMMUTABLE, findFunction(db, "py_agg_default").getVolatility());

        String stableUdtfSql = "create tables function db1.py_table_stable(int) returns array<int> "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2', "
                + "'volatility'='stable');";
        createFunction(stableUdtfSql, ctx);
        Assert.assertEquals(FunctionVolatility.STABLE, findFunction(db, "py_table_stable").getVolatility());
    }

    @Test
    public void testPoolSize() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database python_pool_db;");
        dorisAssert = new DorisAssert(ctx);
        dorisAssert.useDatabase("python_pool_db");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("python_pool_db");
        for (String kind : new String[]{"", "aggregate ", "tables "}) {
            String ret = kind.equals("tables ") ? "array<int>" : "int";
            for (int requested : new int[]{3, 10000}) {
                String name = (kind.isEmpty() ? "scalar_fn" : kind.trim() + "_fn") + requested;
                createFunction("create " + kind + "function python_pool_db." + name
                        + "(int) returns " + ret + " properties('type'='PYTHON_UDF', "
                        + "'symbol'='evaluate', 'runtime_version'='3.10.2', 'pool_size'='" + requested + "');", ctx);
                Function fn = findFunction(db, name);
                Assert.assertEquals(requested, fn.getPoolSize());
                Assert.assertTrue(fn.toSql(false)
                        .contains("\"POOL_SIZE\"=\"" + requested + "\""));
            }
        }
        for (String invalid : new String[]{"0", "-1", "abc", "1.5", "2147483648"}) {
            assertCreateFunctionAnalysisException(ctx,
                    "create function python_pool_db.invalid_fn(int) returns int "
                    + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                    + "'runtime_version'='3.10.2', 'pool_size'='" + invalid + "');",
                    "pool_size must be a positive integer");
        }
    }

    @Test
    public void testJavaUdfRejectsPoolSize() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database java_pool_db;");
        createFunction("create function java_pool_db.java_default(timestamp_ns) returns timestamp_ns "
                + "properties('type'='JAVA_UDF', 'symbol'='org.apache.doris.catalog.TimestampNsUdf');", ctx);
        assertCreateFunctionAnalysisException(ctx,
                "create function java_pool_db.java_pool(timestamp_ns) returns timestamp_ns "
                        + "properties('type'='JAVA_UDF', 'symbol'='org.apache.doris.catalog.TimestampNsUdf', "
                        + "'pool_size'='3');",
                "pool_size property only supports PYTHON_UDF");
        assertCreateFunctionAnalysisException(ctx,
                "create function java_pool_db.rpc_pool(int) returns int "
                        + "properties('type'='RPC', 'object_file'='127.0.0.1:9000', "
                        + "'symbol'='add_int', 'pool_size'='3');",
                "pool_size property only supports PYTHON_UDF");
    }

    @Test
    public void testAutoSuspend() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database python_auto_suspend_db;");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("python_auto_suspend_db");
        for (String kind : new String[]{"", "aggregate ", "tables "}) {
            String prefix = kind.isEmpty() ? "scalar" : kind.trim();
            String ret = kind.equals("tables ") ? "array<int>" : "int";
            String definition = "(int) returns " + ret + " properties('type'='PYTHON_UDF', "
                    + "'symbol'='evaluate', 'runtime_version'='3.10.2'";
            createFunction("create " + kind + "function python_auto_suspend_db." + prefix + "_default"
                    + definition + ");", ctx);
            assertAutoSuspendMetadata(findFunction(db, prefix + "_default"), 14400);
            if (kind.equals("tables ")) {
                assertAutoSuspendMetadata(findFunction(db, prefix + "_default_outer"), 14400);
            }
            long[] values = kind.isEmpty() ? new long[]{-1, 0, 30, 14400, Long.MAX_VALUE} : new long[]{30};
            for (int i = 0; i < values.length; i++) {
                String name = prefix + "_explicit_" + i;
                createFunction("create " + kind + "function python_auto_suspend_db." + name
                        + definition + ", 'auto_suspend'='" + values[i] + "');", ctx);
                assertAutoSuspendMetadata(findFunction(db, name), values[i]);
                if (kind.equals("tables ")) {
                    assertAutoSuspendMetadata(findFunction(db, name + "_outer"), values[i]);
                }
            }
        }
    }

    private void assertAutoSuspendMetadata(Function fn, long expected) {
        Assert.assertEquals(expected, fn.getAutoSuspend());
        Assert.assertTrue(fn.toSql(false)
                .contains("\"AUTO_SUSPEND\"=\"" + expected + "\""));
        Assert.assertEquals(expected, fn.toThrift(fn.getReturnType(), fn.getArgs(), new Boolean[]{true}).getAutoSuspend());
    }

    @Test
    public void testJavaUdfRejectsAutoSuspend() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database java_auto_suspend_db;");
        createFunction("create function java_auto_suspend_db.java_default(timestamp_ns) returns timestamp_ns "
                + "properties('type'='JAVA_UDF', 'symbol'='org.apache.doris.catalog.TimestampNsUdf');", ctx);
        assertCreateFunctionAnalysisException(ctx,
                "create function java_auto_suspend_db.java_auto_suspend(timestamp_ns) returns timestamp_ns "
                        + "properties('type'='JAVA_UDF', 'symbol'='org.apache.doris.catalog.TimestampNsUdf', "
                        + "'auto_suspend'='0');",
                "auto_suspend property only supports PYTHON_UDF");
        assertCreateFunctionAnalysisException(ctx,
                "create function java_auto_suspend_db.rpc_auto_suspend(int) returns int "
                        + "properties('type'='RPC', 'object_file'='127.0.0.1:9000', "
                        + "'symbol'='add_int', 'auto_suspend'='0');",
                "auto_suspend property only supports PYTHON_UDF");
    }

    @Test
    public void testAutoSuspendRejectsInvalidValues() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database invalid_auto_suspend_db;");
        for (String invalid : new String[]{"abc", "1.5", "9223372036854775808", "-9223372036854775809"}) {
            assertCreateFunctionAnalysisException(ctx,
                    "create function invalid_auto_suspend_db.invalid_fn(int) returns int "
                            + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                            + "'runtime_version'='3.10.2', 'auto_suspend'='" + invalid + "');",
                    "auto_suspend must be an integer number of seconds");
        }
        for (String invalid : new String[]{"-2", Long.toString(Long.MIN_VALUE)}) {
            assertCreateFunctionAnalysisException(ctx,
                    "create function invalid_auto_suspend_db.invalid_fn(int) returns int "
                            + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                            + "'runtime_version'='3.10.2', 'auto_suspend'='" + invalid + "');",
                    "auto_suspend must be -1 or a non-negative integer");
        }
    }

    @Test
    public void testCreatePythonFunctionRejectsObjectTypes() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database py_obj_type_db;");
        dorisAssert = new DorisAssert(ctx);
        dorisAssert.useDatabase("py_obj_type_db");

        assertCreateFunctionAnalysisException(ctx, "create function py_obj_type_db.py_bitmap_arg(bitmap) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2');",
                "PYTHON_UDF does not support argument 1 type bitmap");
        assertCreateFunctionAnalysisException(ctx, "create function py_obj_type_db.j_bitmap_arg(bitmap) returns int "
                + "properties('type'='JAVA_UDF', 'symbol'='evaluate');",
                "JAVA_UDF does not support argument 1 type bitmap");
        createFunction("create function py_obj_type_db.j_timestamp_ns(timestamp_ns) returns timestamp_ns "
                + "properties('type'='JAVA_UDF', "
                + "'symbol'='org.apache.doris.catalog.TimestampNsUdf');", ctx);
        createFunction("create function py_obj_type_db.j_timestamp_ns_array(array<timestamp_ns>) "
                + "returns array<timestamp_ns> properties('type'='JAVA_UDF', "
                + "'symbol'='org.apache.doris.catalog.TimestampNsUdf');", ctx);
        assertCreateFunctionAnalysisException(ctx, "create function py_obj_type_db.py_hll_ret(int) returns hll "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2');",
                "PYTHON_UDF does not support return type hll");
        assertCreateFunctionAnalysisException(ctx, "create aggregate function py_obj_type_db.py_quantile_arg"
                + "(quantile_state) returns int properties('type'='PYTHON_UDF', 'symbol'='Agg', "
                + "'runtime_version'='3.10.2');",
                "PYTHON_UDF does not support argument 1 type quantile_state");
        assertCreateFunctionAnalysisException(ctx, "create aggregate function py_obj_type_db.j_quantile_arg"
                + "(quantile_state) returns int properties('type'='JAVA_UDF', 'symbol'='Agg');",
                "JAVA_UDF does not support argument 1 type quantile_state");
        assertCreateFunctionAnalysisException(ctx, "create tables function py_obj_type_db.py_bitmap_table(int) "
                + "returns array<bitmap> properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                + "'runtime_version'='3.10.2');",
                "ARRAY unsupported sub-type: bitmap");
    }

    @Test
    public void testCreatePythonFunctionsRejectFileSignatures() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database py_file_type_db;");
        ctx.setDatabase("py_file_type_db");
        String properties = " properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                + "'runtime_version'='3.10.2');";
        int index = 0;
        for (String kind : ImmutableList.of("function", "aggregate function", "tables function")) {
            for (String fileType : ImmutableList.of("file", "array<file>", "map<string,file>",
                    "struct<f:file>", "array<struct<f:file>>")) {
                String returnType = kind.equals("tables function") ? "array<int>" : "int";
                String argumentName = "file_arg_" + index++;
                assertCreateFunctionAnalysisException(ctx,
                        "create " + kind + " py_file_type_db." + argumentName + "(" + fileType
                                + ") returns " + returnType + properties,
                        "PYTHON_UDF does not support argument 1");
                String outputType = kind.equals("tables function") ? "array<" + fileType + ">" : fileType;
                String returnName = "file_return_" + index++;
                assertCreateFunctionAnalysisException(ctx,
                        "create " + kind + " py_file_type_db." + returnName + "(int) returns "
                                + outputType + properties,
                        "PYTHON_UDF does not support return");
            }
        }
        for (String fileType : ImmutableList.of("file", "array<file>", "map<string,file>", "struct<f:file>")) {
            String name = "file_state_" + index++;
            assertCreateFunctionAnalysisException(ctx,
                    "create aggregate function py_file_type_db." + name
                            + "(int) returns int intermediate " + fileType + properties,
                    "PYTHON_UDF does not support intermediate");
        }
    }

    @Test
    public void testCreatePythonFunctionsStillAcceptOrdinaryTypes() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database py_normal_type_db;");
        ctx.setDatabase("py_normal_type_db");
        int index = 0;
        for (String kind : ImmutableList.of("function", "aggregate function", "tables function")) {
            for (String type : ImmutableList.of("int", "string", "array<int>", "map<string,int>",
                    "struct<v:int,s:string>")) {
                String outputType = kind.equals("tables function") ? "array<" + type + ">" : type;
                String name = "ordinary_" + index++;
                createFunction("create " + kind + " py_normal_type_db." + name + "(" + type + ") returns "
                        + outputType + " properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                        + "'runtime_version'='3.10.2');", ctx);
                Assert.assertNotNull(findFunction(
                        Env.getCurrentInternalCatalog().getDbNullable("py_normal_type_db"), name));
            }
        }
    }

    @Test
    public void testDropFunctionReturnsCurrentGenerationId() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database drop_function_id_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("drop_function_id_db");
        Assert.assertNotNull(db);

        Function firstGeneration = createJavaUdf("drop_function_id_db", "generation_fn", Type.INT);
        db.addFunction(firstGeneration, false);
        Assert.assertEquals(ImmutableList.of(firstGeneration.getId()),
                db.dropFunction(searchDesc(firstGeneration), false));

        Function secondGeneration = createJavaUdf("drop_function_id_db", "generation_fn", Type.INT);
        db.addFunction(secondGeneration, false);
        Assert.assertNotEquals(firstGeneration.getId(), secondGeneration.getId());
        Assert.assertEquals(ImmutableList.of(secondGeneration.getId()),
                db.dropFunction(searchDesc(secondGeneration), false));
    }

    @Test
    public void testDropGlobalFunctionReturnsCurrentGenerationId() throws Exception {
        GlobalFunctionMgr globalFunctionMgr = Env.getCurrentEnv().getGlobalFunctionMgr();
        Function function = createJavaUdf(null, "drop_global_function_id_fn", Type.INT);
        FunctionSearchDesc functionDesc = searchDesc(function);
        globalFunctionMgr.dropFunction(functionDesc, true);

        globalFunctionMgr.addFunction(function, false);
        Assert.assertEquals(ImmutableList.of(function.getId()),
                globalFunctionMgr.dropFunction(functionDesc, false));
    }

    @Test
    public void testCreateGlobalFunction() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        ctx.getSessionVariable().setEnableFoldConstantByBe(false);

        // 1. create database db2
        createDatabase(ctx, "create database db2;");

        createTable("create table db2.tbl1(k1 int, k2 bigint, k3 varchar(10), k4 char(5)) duplicate key(k1) "
                + "distributed by hash(k2) buckets 1 properties('replication_num' = '1');", ctx);

        dorisAssert = new DorisAssert(ctx);
        dorisAssert.useDatabase("db2");

        Database db = Env.getCurrentInternalCatalog().getDbNullable("db2");
        Assert.assertNotNull(db);

        // 2. create global function

        String createFuncStr
                = "create global alias function id_masking(bigint) with parameter(id) as concat(left(id,3),'****',right(id,4));";
        createFunction(createFuncStr, ctx);
        List<Function> functions = Env.getCurrentEnv().getGlobalFunctionMgr().getFunctions();
        Assert.assertEquals(1, functions.size());

        String queryStr = "select id_masking(13888888888);";
        testFunctionQuery(ctx, queryStr, true);

        queryStr = "select id_masking(k1) from db2.tbl1";
        Assert.assertTrue(containsIgnoreCase(dorisAssert.query(queryStr).explainQuery(),
                "concat(left(CAST(CAST(k1 as BIGINT) AS VARCHAR(65533)), 3), '****',"
                        + " right(CAST(CAST(k1 AS BIGINT) AS VARCHAR(65533)), 4))"));
    }

    @Test
    public void testDisabledUdfDoesNotFetchFile() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database disabled_udf_db;");

        AtomicInteger requestCount = new AtomicInteger(0);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            requestCount.incrementAndGet();
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();

        boolean oldRunningUnitTest = FeConstants.runningUnitTest;
        boolean oldEnableJavaUdf = Config.enable_java_udf;
        boolean oldEnablePythonUdf = Config.enable_python_udf;
        try {
            FeConstants.runningUnitTest = false;
            String url = "http://127.0.0.1:" + server.getAddress().getPort() + "/test.jar";

            Config.enable_java_udf = false;
            assertCreateFunctionAnalysisException(ctx,
                    "create function disabled_udf_db.java_disabled(int) returns int properties("
                            + "'symbol'='evaluate', 'file'='" + url + "');",
                    "java_udf has been disabled.");
            Assert.assertEquals(0, requestCount.get());

            Config.enable_python_udf = false;
            assertCreateFunctionAnalysisException(ctx,
                    "create function disabled_udf_db.python_disabled(int) returns int properties("
                            + "'type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2', "
                            + "'file'='" + url + "');",
                    "python_udf has been disabled.");
            Assert.assertEquals(0, requestCount.get());
        } finally {
            FeConstants.runningUnitTest = oldRunningUnitTest;
            Config.enable_java_udf = oldEnableJavaUdf;
            Config.enable_python_udf = oldEnablePythonUdf;
            server.stop(0);
        }
    }

    private void testFunctionQuery(ConnectContext ctx, String queryStr, Boolean isStringLiteral) throws Exception {
        ctx.getState().reset();
        StmtExecutor stmtExecutor = new StmtExecutor(ctx, queryStr);
        stmtExecutor.execute();
        Assert.assertNotEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
        Planner planner = stmtExecutor.planner();
        Assert.assertEquals(1, planner.getFragments().size());
        PlanFragment fragment = planner.getFragments().get(0);
        Assert.assertTrue(fragment.getPlanRoot() instanceof UnionNode);
        UnionNode unionNode = (UnionNode) fragment.getPlanRoot();
        List<List<Expr>> constExprLists = Deencapsulation.getField(unionNode, "materializedConstExprLists");
        Assert.assertEquals(1, constExprLists.size());
        Assert.assertEquals(1, constExprLists.get(0).size());
        if (isStringLiteral) {
            Assert.assertTrue(constExprLists.get(0).get(0) instanceof StringLiteral);
        } else {
            Assert.assertTrue(constExprLists.get(0).get(0) instanceof FunctionCallExpr);
        }
    }

    private void createTable(String sql, ConnectContext connectContext) throws Exception {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan parsed = nereidsParser.parseSingle(sql);
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, sql);
        connectContext.setStatementContext(new StatementContext());
        if (parsed instanceof CreateTableCommand) {
            ((CreateTableCommand) parsed).run(connectContext, stmtExecutor);
        }
    }

    private void createDatabase(ConnectContext ctx, String createDbStmtStr) throws Exception {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan logicalPlan = nereidsParser.parseSingle(createDbStmtStr);
        StmtExecutor stmtExecutor = new StmtExecutor(ctx, createDbStmtStr);
        if (logicalPlan instanceof CreateDatabaseCommand) {
            ((CreateDatabaseCommand) logicalPlan).run(ctx, stmtExecutor);
        }

        System.out.println(Env.getCurrentInternalCatalog().getDbNames());
    }

    private void createFunction(String sql, ConnectContext connectContext) throws Exception {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan parsed = nereidsParser.parseSingle(sql);
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, sql);
        connectContext.setStatementContext(new StatementContext());
        if (parsed instanceof CreateFunctionCommand) {
            ((CreateFunctionCommand) parsed).run(connectContext, stmtExecutor);
        }
    }

    private void assertCreateFunctionAnalysisException(ConnectContext ctx, String sql, String message) {
        Exception exception = Assert.assertThrows(Exception.class, () -> createFunction(sql, ctx));
        Assert.assertTrue("Expected error to contain: " + message + ", actual: " + exception.getMessage(),
                exception.getMessage().contains(message));
    }

    private boolean containsIgnoreCase(String str, String sub) {
        return str.toLowerCase().contains(sub.toLowerCase());
    }

    private Function findFunction(Database db, String functionName) {
        for (Function function : db.getFunctions()) {
            if (functionName.equals(function.functionName())) {
                return function;
            }
        }
        throw new AssertionError("function not found: " + functionName);
    }

    private Function createJavaUdf(String dbName, String functionName, Type... argTypes) throws Exception {
        return ScalarFunction.createUdf(TFunctionBinaryType.JAVA_UDF,
                new FunctionName(dbName, functionName), argTypes, Type.INT, false,
                URI.create("file:///tmp/" + functionName + ".jar"), "evaluate", null, null);
    }

    private FunctionSearchDesc searchDesc(Function function) {
        return new FunctionSearchDesc(function.getFunctionName(), function.getArgs(), function.hasVarArgs());
    }
}
