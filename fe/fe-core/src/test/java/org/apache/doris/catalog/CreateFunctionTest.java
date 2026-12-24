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
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.GenericPool;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.util.URI;
import org.apache.doris.journal.JournalEntity;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.udf.UdfBuilder;
import org.apache.doris.nereids.trees.plans.commands.CreateDatabaseCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateFunctionCommand;
import org.apache.doris.nereids.trees.plans.commands.CreateTableCommand;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.persist.CreateFunctionInfo;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.OperationType;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.Planner;
import org.apache.doris.planner.UnionNode;
import org.apache.doris.proto.FunctionService;
import org.apache.doris.proto.PFunctionServiceGrpc;
import org.apache.doris.proto.Types;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.QueryState;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.system.Backend;
import org.apache.doris.system.SystemInfoService;
import org.apache.doris.thrift.BackendService;
import org.apache.doris.thrift.TGetSpecificPythonPackageVersionsResponse;
import org.apache.doris.thrift.TNetworkAddress;
import org.apache.doris.thrift.TStatus;
import org.apache.doris.thrift.TStatusCode;
import org.apache.doris.utframe.DorisAssert;
import org.apache.doris.utframe.TestWithFeService;
import org.apache.doris.utframe.UtFrameUtils;

import com.google.common.collect.ImmutableList;
import com.sun.net.httpserver.HttpServer;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.apache.thrift.transport.TTransportException;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/*
 * Author: Chenmingyu
 * Date: Feb 16, 2020
 */

public class CreateFunctionTest extends TestWithFeService {
    private CreateFunctionCommand.PackageResolver resolver = (version, packages) -> {
        Assertions.assertFalse(Thread.holdsLock(CreateFunctionCommand.class));
        return ImmutableList.of("packaging==24.2", "six==1.17.0");
    };

    private DorisAssert dorisAssert;

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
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
            Assertions.assertNotNull(received.get());
            Assertions.assertEquals(Types.PGenericType.TypeId.UUID,
                    received.get().getFunction().getInputs(0).getId());
            Assertions.assertEquals(Types.PGenericType.TypeId.UUID,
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
        Assertions.assertNotNull(db);

        // create alias function
        String createFuncStr
                = "create alias function db1.id_masking(bigint) with parameter(id) as concat(left(id,3),'****',right(id,4));";
        createFunction(createFuncStr, ctx);

        List<Function> functions = db.getFunctions();
        Assertions.assertEquals(1, functions.size());

        String queryStr = "select db1.id_masking(13888888888);";
        ctx.getState().reset();
        StmtExecutor stmtExecutor = new StmtExecutor(ctx, queryStr);
        stmtExecutor.execute();
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
        Planner planner = stmtExecutor.planner();
        Assertions.assertEquals(1, planner.getFragments().size());
        PlanFragment fragment = planner.getFragments().get(0);
        Assertions.assertTrue(fragment.getPlanRoot() instanceof UnionNode);
        UnionNode unionNode = (UnionNode) fragment.getPlanRoot();
        List<List<Expr>> constExprLists = Deencapsulation.getField(unionNode, "materializedConstExprLists");
        Assertions.assertEquals(1, constExprLists.size());
        Assertions.assertEquals(1, constExprLists.get(0).size());
        Assertions.assertTrue(constExprLists.get(0).get(0) instanceof StringLiteral);

        queryStr = "select db1.id_masking(k1) from db1.tbl1";
        Assertions.assertTrue(containsIgnoreCase(dorisAssert.query(queryStr).explainQuery(),
                "concat(left(CAST(CAST(k1 as BIGINT) AS VARCHAR(65533)), 3), '****',"
                        + " right(CAST(CAST(k1 AS BIGINT) AS VARCHAR(65533)), 4))"));

        String pythonUdfSql = "create function db1.py_stable(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                + "'runtime_version'='3.10.2', 'volatility'='stable');";
        createFunction(pythonUdfSql, ctx);
        Assertions.assertEquals(2, db.getFunctions().size());
        Function pythonFn = findFunction(db, "py_stable");
        Assertions.assertEquals(FunctionVolatility.STABLE, pythonFn.getVolatility());
        Assertions.assertTrue(FunctionToSqlConverter.toSql(pythonFn, false).contains("\"VOLATILITY\"=\"stable\""));

        String defaultVolatileSql = "create function db1.py_default(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2');";
        createFunction(defaultVolatileSql, ctx);
        Assertions.assertEquals(FunctionVolatility.VOLATILE, findFunction(db, "py_default").getVolatility());
        Assertions.assertEquals(3, findFunction(db, "py_default").getPoolSize());

        String defaultImmutableUdafSql = "create aggregate function db1.py_agg_default(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='Agg', 'runtime_version'='3.10.2');";
        createFunction(defaultImmutableUdafSql, ctx);
        Assertions.assertEquals(FunctionVolatility.IMMUTABLE, findFunction(db, "py_agg_default").getVolatility());

        String stableUdtfSql = "create tables function db1.py_table_stable(int) returns array<int> "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2', "
                + "'volatility'='stable');";
        createFunction(stableUdtfSql, ctx);
        Assertions.assertEquals(FunctionVolatility.STABLE, findFunction(db, "py_table_stable").getVolatility());
    }

    @Test
    public void testPythonRuntimeVersions() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database python_runtime_version_db;");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("python_runtime_version_db");
        for (String runtime : new String[]{"3.11", "3.11.17"}) {
            for (String kind : new String[]{"", "aggregate ", "tables "}) {
                String name = "runtime_" + runtime.replace('.', '_') + "_" + kind.trim();
                String ret = kind.equals("tables ") ? "array<int>" : "int";
                createFunction("create " + kind + "function python_runtime_version_db." + name
                        + "(int) returns " + ret + " properties('type'='PYTHON_UDF', "
                        + "'symbol'='evaluate', 'runtime_version'='" + runtime + "');", ctx);
                Function fn = findFunction(db, name);
                Assertions.assertEquals(runtime, fn.getRuntimeVersion());
                Assertions.assertEquals(runtime, FunctionToThriftConverter.toThrift(
                        fn, fn.getReturnType(), fn.getArgs(), new Boolean[]{true}).getRuntimeVersion());
            }
        }
        for (String invalid : new String[]{"3", "3.11.", "3.11.17.1", "3.11x", "2.7"}) {
            assertCreateFunctionAnalysisException(ctx,
                    "create function python_runtime_version_db.invalid_fn(int) returns int "
                            + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                            + "'runtime_version'='" + invalid + "');",
                    "Invalid Python runtime version");
        }
    }

    @Test
    public void testPythonPackageValidation() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database python_package_validation_db;");
        for (String invalid : new String[]{"null", "{}", "[1]", "[null]", "[\"\"]", "not json",
                "[\"" + "a".repeat(257) + "\"]", "[" + "\"p\",".repeat(64) + "\"p\"]",
                "[\"" + "a".repeat(16384) + "\"]", "[packaging]", "[\"packaging\",]", "[\"packaging\"] trailing",
                "[\"pkg[extra]\"]", "[\"https://example.com/pkg.whl\"]", "[\"../pkg\"]",
                "[\"pkg @ https://example.com/pkg.whl\"]", "[\"--index-url=example.com\"]",
                "[\"pkg.whl\"]", "[\"pkg.WHL\"]", "[\"pkg.tar\"]", "[\"pkg.tar.xz\"]",
                "[\"pkg; python_version>3\"]"}) {
            assertCreateFunctionAnalysisException(ctx,
                    "create function python_package_validation_db.invalid_fn(int) returns int "
                            + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                            + "'runtime_version'='3.12.11', 'package'='" + invalid + "');",
                    "package");
        }
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("python_package_validation_db");
        String[] valid = {"packaging", "pkg>=1.0,<2", "pkg~=1.4", "pkg==1.*",
                "pkg!=1.0,<=2.0", "pkg>1.0", "pkg===1.2", "pkg (>=1.0, <2.0)",
                "my_pkg-name.test==1!2.0rc1+local"};
        for (int i = 0; i < valid.length; i++) {
            createFunction("create function python_package_validation_db.valid_fn_" + i + "(int) returns int "
                    + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                    + "'runtime_version'='3.12.11', 'package'='[\"" + valid[i] + "\"]');", ctx);
            Assertions.assertEquals(ImmutableList.of(valid[i]), findFunction(db, "valid_fn_" + i).getPythonPackages());
        }
    }

    @Test
    public void testPythonPackageMetadata() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database python_package_db;");
        ctx.setDatabase("python_package_db");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("python_package_db");
        List<String> expected = ImmutableList.of("packaging>=24");
        List<String> locked = ImmutableList.of("packaging==24.2", "six==1.17.0");
        for (String kind : new String[]{"", "aggregate ", "tables "}) {
            String name = kind.isEmpty() ? "scalar_fn" : kind.trim() + "_fn";
            String ret = kind.equals("tables ") ? "array<int>" : "int";
            createFunction("create " + kind + "function python_package_db." + name
                    + "(int) returns " + ret + " properties('type'='PYTHON_UDF', "
                    + "'symbol'='evaluate', 'runtime_version'='3.12.11', "
                    + "'package'='[\"packaging>=24\"]');", ctx);
            Function fn = findFunction(db, name);
            Assertions.assertEquals(expected, fn.getPythonPackages());
            Assertions.assertEquals(expected, fn.clone().getPythonPackages());
            Assertions.assertEquals(locked, FunctionToThriftConverter.toThrift(
                    fn, fn.getReturnType(), fn.getArgs(), new Boolean[]{true}).getPythonPackages());
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            fn.write(new DataOutputStream(bytes));
            Function restored = Function.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            Assertions.assertEquals(expected, restored.getPythonPackages());
            String ddl = FunctionToSqlConverter.toSql(fn, false);
            Assertions.assertTrue(ddl.contains("packaging>=24"), ddl);
            Assertions.assertFalse(ddl.contains("six=="), ddl);
            Assertions.assertEquals(locked, restored.getResolvedPythonPackages());
            Assertions.assertEquals(locked, fn.clone().getResolvedPythonPackages());
            createFunction(ddl.replace(name + "(", name + "_copy("), ctx);
            Assertions.assertEquals(expected, findFunction(db, name + "_copy").getPythonPackages());
            if (kind.equals("tables ")) {
                Assertions.assertEquals(expected, findFunction(db, name + "_outer").getPythonPackages());
                Assertions.assertEquals(locked, findFunction(db, name + "_outer").getResolvedPythonPackages());
                restored.getFunctionName().setFn("replayed_packages");
                JournalEntity journal = new JournalEntity();
                journal.setOpCode(OperationType.OP_ADD_FUNCTIONS);
                journal.setData(new CreateFunctionInfo(ImmutableList.of(restored, createOuterTableFunction(restored))));
                bytes.reset();
                journal.write(new DataOutputStream(bytes));
                JournalEntity replay = new JournalEntity();
                replay.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
                EditLog.loadJournal(Env.getCurrentEnv(), 0L, replay);
                Assertions.assertEquals(locked, findFunction(db, "replayed_packages").getResolvedPythonPackages());
                Assertions.assertEquals(locked,
                        findFunction(db, "replayed_packages_outer").getResolvedPythonPackages());
            }
        }
        createFunction("create function python_package_db.no_packages(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.12.11');", ctx);
        Assertions.assertTrue(findFunction(db, "no_packages").getPythonPackages().isEmpty());
        createFunction("create function python_package_db.empty_packages(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.12.11', "
                + "'package'='[]');", ctx);
        Assertions.assertTrue(findFunction(db, "empty_packages").getPythonPackages().isEmpty());
        assertCreateFunctionAnalysisException(ctx,
                "create function python_package_db.java_fn(timestamp_ns) returns timestamp_ns "
                        + "properties('type'='JAVA_UDF', 'symbol'='org.apache.doris.catalog.TimestampNsUdf', "
                        + "'package'='[\"packaging\"]');",
                "package property only supports PYTHON_UDF");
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
                Assertions.assertEquals(requested, fn.getPoolSize());
                Assertions.assertTrue(FunctionToSqlConverter.toSql(fn, false)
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
        Assertions.assertEquals(expected, fn.getAutoSuspend());
        Assertions.assertTrue(FunctionToSqlConverter.toSql(fn, false)
                .contains("\"AUTO_SUSPEND\"=\"" + expected + "\""));
        Assertions.assertEquals(expected, FunctionToThriftConverter.toThrift(
                fn, fn.getReturnType(), fn.getArgs(), new Boolean[]{true}).getAutoSuspend());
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
                Assertions.assertNotNull(findFunction(
                        Env.getCurrentInternalCatalog().getDbNullable("py_normal_type_db"), name));
            }
        }
    }

    @Test
    public void testCreateFunctionRejectsBuiltinAggStateCombinatorNames() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database reserved_function_db;");
        String expectedMessage = "is reserved for built-in aggregate state combinators";

        assertCreateFunctionAnalysisException(ctx,
                "create alias function reserved_function_db.avg_combine(int, int) "
                        + "with parameter(lhs, rhs) as lhs + rhs;",
                expectedMessage);
        assertCreateFunctionAnalysisException(ctx,
                "create function reserved_function_db.avg_union(int) returns int "
                        + "properties('type'='JAVA_UDF', 'symbol'='evaluate');",
                expectedMessage);
        assertCreateFunctionAnalysisException(ctx,
                "create aggregate function reserved_function_db.avg_merge(int) returns int "
                        + "properties('type'='JAVA_UDF', 'symbol'='Agg');",
                expectedMessage);
        assertCreateFunctionAnalysisException(ctx,
                "create tables function reserved_function_db.avg_foreach(int) returns array<int> "
                        + "properties('type'='JAVA_UDF', 'symbol'='evaluate');",
                expectedMessage);
        assertCreateFunctionAnalysisException(ctx,
                "create global alias function avg_state(int) with parameter(value) as value;",
                expectedMessage);

        createFunction("create alias function reserved_function_db.abs_combine(int) "
                + "with parameter(value) as abs(value);", ctx);
        Database db = Env.getCurrentInternalCatalog().getDbNullable("reserved_function_db");
        Assertions.assertNotNull(db);
        Assertions.assertNotNull(findFunction(db, "abs_combine"));
    }

    @Test
    public void testCreateFunctionRollbackOnlyFailedOverload() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database rollback_function_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("rollback_function_db");
        Assertions.assertNotNull(db);

        EditLog editLog = Env.getCurrentEnv().getEditLog();
        EditLog spyEditLog = Mockito.spy(editLog);
        Mockito.doNothing().when(spyEditLog).logAddFunction(Mockito.any(Function.class));
        Env.getCurrentEnv().setEditLog(spyEditLog);
        try (MockedStatic<FunctionUtil> mockedFunctionUtil = Mockito.mockStatic(FunctionUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            Function existingFunction = createJavaUdf("rollback_function_db", "rollback_fn", Type.INT);
            db.addFunction(existingFunction, false);
            Assertions.assertSame(existingFunction, db.getFunction(searchDesc(existingFunction)));

            Mockito.clearInvocations(spyEditLog);
            Function failedFunction = createJavaUdf("rollback_function_db", "rollback_fn", Type.BIGINT);
            mockedFunctionUtil.when(() -> FunctionUtil.translateToNereidsThrows(
                    "rollback_function_db", failedFunction)).thenThrow(new RuntimeException("translate failed"));

            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> db.addFunction(failedFunction, false));
            Assertions.assertEquals("translate failed", exception.getMessage());
            Mockito.verify(spyEditLog, Mockito.never()).logAddFunction(Mockito.any(Function.class));
            Assertions.assertSame(existingFunction, db.getFunction(searchDesc(existingFunction)));
            Assertions.assertThrows(AnalysisException.class, () -> db.getFunction(searchDesc(failedFunction)));
            mockedFunctionUtil.verify(() -> FunctionUtil.removeFunctionImpl(
                    Mockito.eq(failedFunction), Mockito.eq(true), Mockito.any()));
        } finally {
            Env.getCurrentEnv().setEditLog(editLog);
        }
    }

    @Test
    public void testDropFunctionReturnsCurrentGenerationId() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database drop_function_id_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("drop_function_id_db");
        Assertions.assertNotNull(db);

        Function firstGeneration = createJavaUdf("drop_function_id_db", "generation_fn", Type.INT);
        db.addFunction(firstGeneration, false);
        Assertions.assertEquals(ImmutableList.of(firstGeneration.getId()),
                db.dropFunction(searchDesc(firstGeneration), false));

        Function secondGeneration = createJavaUdf("drop_function_id_db", "generation_fn", Type.INT);
        db.addFunction(secondGeneration, false);
        Assertions.assertNotEquals(firstGeneration.getId(), secondGeneration.getId());
        Assertions.assertEquals(ImmutableList.of(secondGeneration.getId()),
                db.dropFunction(searchDesc(secondGeneration), false));
    }

    @Test
    public void testDropGlobalFunctionReturnsCurrentGenerationId() throws Exception {
        GlobalFunctionMgr globalFunctionMgr = Env.getCurrentEnv().getGlobalFunctionMgr();
        Function function = createJavaUdf(null, "drop_global_function_id_fn", Type.INT);
        FunctionSearchDesc functionDesc = searchDesc(function);
        globalFunctionMgr.dropFunction(functionDesc, true);

        globalFunctionMgr.addFunction(function, false);
        Assertions.assertEquals(ImmutableList.of(function.getId()),
                globalFunctionMgr.dropFunction(functionDesc, false));
    }

    @Test
    public void testCreateTableFunctionRollbackWhenOuterFunctionFails() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database rollback_table_function_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("rollback_table_function_db");
        Assertions.assertNotNull(db);

        EditLog editLog = Env.getCurrentEnv().getEditLog();
        EditLog spyEditLog = Mockito.spy(editLog);
        Mockito.doNothing().when(spyEditLog).logAddFunction(Mockito.any(Function.class));
        Mockito.doNothing().when(spyEditLog).logAddFunctions(Mockito.anyList());
        Env.getCurrentEnv().setEditLog(spyEditLog);
        try (MockedStatic<FunctionUtil> mockedFunctionUtil = Mockito.mockStatic(FunctionUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            Function tableFunction = createJavaUdtf("rollback_table_function_db", "rollback_table_fn", Type.INT);
            mockedFunctionUtil.when(() -> FunctionUtil.translateToNereidsThrows(
                    Mockito.eq("rollback_table_function_db"), Mockito.any(Function.class)))
                    .thenAnswer(invocation -> {
                        Function function = invocation.getArgument(1);
                        if ("rollback_table_fn_outer".equals(function.functionName())) {
                            throw new RuntimeException("outer translate failed");
                        }
                        return true;
                    });

            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> db.addTableFunction(tableFunction, false));
            Assertions.assertEquals("outer translate failed", exception.getMessage());
            Mockito.verify(spyEditLog, Mockito.never()).logAddFunction(Mockito.any(Function.class));
            Mockito.verify(spyEditLog, Mockito.never()).logAddFunctions(Mockito.anyList());
            Assertions.assertThrows(AnalysisException.class, () -> db.getFunction(searchDesc(tableFunction)));
            Assertions.assertThrows(AnalysisException.class,
                    () -> db.getFunction(searchDesc("rollback_table_function_db", "rollback_table_fn_outer",
                            Type.INT)));
            mockedFunctionUtil.verify(() -> FunctionUtil.removeFunctionImpl(
                    Mockito.argThat(function -> "rollback_table_fn".equals(function.functionName())),
                    Mockito.eq(true), Mockito.any()));
            mockedFunctionUtil.verify(() -> FunctionUtil.removeFunctionImpl(
                    Mockito.argThat(function -> "rollback_table_fn_outer".equals(function.functionName())),
                    Mockito.eq(true), Mockito.any()));
            mockedFunctionUtil.verify(() -> FunctionUtil.dropFromNereids(Mockito.eq("rollback_table_function_db"),
                    Mockito.argThat(function -> "rollback_table_fn".equals(function.getName().getFunction()))));
            mockedFunctionUtil.verify(() -> FunctionUtil.dropFromNereids(Mockito.eq("rollback_table_function_db"),
                    Mockito.argThat(function -> "rollback_table_fn_outer".equals(function.getName().getFunction()))));
        } finally {
            Env.getCurrentEnv().setEditLog(editLog);
        }
    }

    @Test
    public void testCreateTableFunctionRollbackKeepsVariadicNereidsOverload() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database rollback_table_function_vararg_db;");
        ctx.setDatabase("rollback_table_function_vararg_db");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("rollback_table_function_vararg_db");
        Assertions.assertNotNull(db);

        EditLog editLog = Env.getCurrentEnv().getEditLog();
        EditLog spyEditLog = Mockito.spy(editLog);
        Mockito.doNothing().when(spyEditLog).logAddFunction(Mockito.any(Function.class));
        Mockito.doNothing().when(spyEditLog).logAddFunctions(Mockito.anyList());
        Env.getCurrentEnv().setEditLog(spyEditLog);
        try (MockedStatic<FunctionUtil> mockedFunctionUtil = Mockito.mockStatic(FunctionUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedFunctionUtil.when(() -> FunctionUtil.translateToNereidsThrows(
                    Mockito.eq("rollback_table_function_vararg_db"),
                    Mockito.argThat(function -> "rollback_vararg_table_fn_outer".equals(function.functionName()))))
                    .thenThrow(new RuntimeException("outer translate failed"));

            Function variadicFunction = createJavaUdtf(
                    "rollback_table_function_vararg_db", "rollback_vararg_table_fn", Type.INT);
            variadicFunction.setHasVarArgs(true);
            db.addFunction(variadicFunction, false);
            Assertions.assertSame(variadicFunction, db.getFunction(searchDesc(variadicFunction)));
            assertSingleVariadicUdfBuilder("rollback_table_function_vararg_db", "rollback_vararg_table_fn");

            Mockito.clearInvocations(spyEditLog);
            Function tableFunction = createJavaUdtf(
                    "rollback_table_function_vararg_db", "rollback_vararg_table_fn", Type.INT);
            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> db.addTableFunction(tableFunction, false));
            Assertions.assertEquals("outer translate failed", exception.getMessage());
            Mockito.verify(spyEditLog, Mockito.never()).logAddFunction(Mockito.any(Function.class));
            Mockito.verify(spyEditLog, Mockito.never()).logAddFunctions(Mockito.anyList());
            Assertions.assertThrows(AnalysisException.class, () -> db.getFunction(searchDesc(tableFunction)));
            Assertions.assertSame(variadicFunction, db.getFunction(searchDesc(variadicFunction)));
            assertSingleVariadicUdfBuilder("rollback_table_function_vararg_db", "rollback_vararg_table_fn");
        } finally {
            Env.getCurrentEnv().setEditLog(editLog);
        }
    }

    @Test
    public void testCreateTableFunctionIfNotExistsSkipsExistingPair() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database existing_table_function_pair_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("existing_table_function_pair_db");
        Assertions.assertNotNull(db);

        EditLog editLog = Env.getCurrentEnv().getEditLog();
        EditLog spyEditLog = Mockito.spy(editLog);
        Mockito.doNothing().when(spyEditLog).logAddFunction(Mockito.any(Function.class));
        Mockito.doNothing().when(spyEditLog).logAddFunctions(Mockito.anyList());
        Env.getCurrentEnv().setEditLog(spyEditLog);
        try (MockedStatic<FunctionUtil> mockedFunctionUtil = Mockito.mockStatic(FunctionUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedFunctionUtil.when(() -> FunctionUtil.translateToNereidsThrows(
                    Mockito.eq("existing_table_function_pair_db"), Mockito.any(Function.class)))
                    .thenReturn(true);
            Function existingFunction = createJavaUdtf(
                    "existing_table_function_pair_db", "existing_table_pair_fn", Type.INT);
            Function existingOuterFunction = createJavaUdtf(
                    "existing_table_function_pair_db", "existing_table_pair_fn_outer", Type.INT);
            db.addFunction(existingFunction, false);
            db.addFunction(existingOuterFunction, false);
            Assertions.assertSame(existingFunction, db.getFunction(searchDesc(existingFunction)));
            Assertions.assertSame(existingOuterFunction, db.getFunction(searchDesc(existingOuterFunction)));

            Mockito.clearInvocations(spyEditLog);
            Function tableFunction = createJavaUdtf(
                    "existing_table_function_pair_db", "existing_table_pair_fn", Type.INT);
            db.addTableFunction(tableFunction, true);

            Mockito.verify(spyEditLog, Mockito.never()).logAddFunction(Mockito.any(Function.class));
            Mockito.verify(spyEditLog, Mockito.never()).logAddFunctions(Mockito.anyList());
            Assertions.assertSame(existingFunction, db.getFunction(searchDesc(existingFunction)));
            Assertions.assertSame(existingOuterFunction, db.getFunction(searchDesc(existingOuterFunction)));
        } finally {
            Env.getCurrentEnv().setEditLog(editLog);
        }
    }

    @Test
    public void testCreateTableFunctionLogsPairAtomically() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database atomic_table_function_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("atomic_table_function_db");
        Assertions.assertNotNull(db);

        EditLog editLog = Env.getCurrentEnv().getEditLog();
        EditLog spyEditLog = Mockito.spy(editLog);
        Mockito.doNothing().when(spyEditLog).logAddFunction(Mockito.any(Function.class));
        Mockito.doNothing().when(spyEditLog).logAddFunctions(Mockito.anyList());
        Env.getCurrentEnv().setEditLog(spyEditLog);
        try (MockedStatic<FunctionUtil> mockedFunctionUtil = Mockito.mockStatic(FunctionUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            mockedFunctionUtil.when(() -> FunctionUtil.translateToNereidsThrows(
                    Mockito.eq("atomic_table_function_db"), Mockito.any(Function.class)))
                    .thenReturn(true);
            Function tableFunction = createJavaUdtf("atomic_table_function_db", "atomic_table_fn", Type.INT);

            db.addTableFunction(tableFunction, false);

            Mockito.verify(spyEditLog, Mockito.never()).logAddFunction(Mockito.any(Function.class));
            Mockito.verify(spyEditLog).logAddFunctions(Mockito.argThat(functions ->
                    functions.size() == 2
                            && "atomic_table_fn".equals(functions.get(0).functionName())
                            && "atomic_table_fn_outer".equals(functions.get(1).functionName())));
            Assertions.assertSame(tableFunction, db.getFunction(searchDesc(tableFunction)));
            Assertions.assertNotNull(db.getFunction(searchDesc("atomic_table_function_db", "atomic_table_fn_outer",
                    Type.INT)));
        } finally {
            Env.getCurrentEnv().setEditLog(editLog);
        }
    }

    @Test
    public void testCreateTableFunctionJournalReplayRestoresPair() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database replay_table_function_db;");
        Database db = Env.getCurrentInternalCatalog().getDbNullable("replay_table_function_db");
        Assertions.assertNotNull(db);

        Function tableFunction = createJavaUdtf("replay_table_function_db", "replay_table_fn", Type.INT);
        Function outerFunction = createOuterTableFunction(tableFunction);
        JournalEntity journalEntity = new JournalEntity();
        journalEntity.setOpCode(OperationType.OP_ADD_FUNCTIONS);
        journalEntity.setData(new CreateFunctionInfo(ImmutableList.of(tableFunction, outerFunction)));

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        journalEntity.write(new DataOutputStream(outputStream));
        JournalEntity replayJournalEntity = new JournalEntity();
        replayJournalEntity.readFields(new DataInputStream(new ByteArrayInputStream(outputStream.toByteArray())));

        Assertions.assertEquals(OperationType.OP_ADD_FUNCTIONS, replayJournalEntity.getOpCode());
        Assertions.assertTrue(replayJournalEntity.getData() instanceof CreateFunctionInfo);
        Assertions.assertEquals(2, ((CreateFunctionInfo) replayJournalEntity.getData()).getFunctions().size());
        EditLog.loadJournal(Env.getCurrentEnv(), 0L, replayJournalEntity);
        Assertions.assertNotNull(db.getFunction(searchDesc(tableFunction)));
        Assertions.assertNotNull(db.getFunction(searchDesc(outerFunction)));
    }

    @Test
    public void testCreateGlobalFunctionRollbackOnlyFailedOverload() throws Exception {
        GlobalFunctionMgr globalFunctionMgr = Env.getCurrentEnv().getGlobalFunctionMgr();
        FunctionSearchDesc existingFunctionDesc = searchDesc(null, "rollback_global_fn", Type.INT);
        FunctionSearchDesc failedFunctionDesc = searchDesc(null, "rollback_global_fn", Type.BIGINT);
        globalFunctionMgr.dropFunction(existingFunctionDesc, true);
        globalFunctionMgr.dropFunction(failedFunctionDesc, true);

        EditLog editLog = Env.getCurrentEnv().getEditLog();
        EditLog spyEditLog = Mockito.spy(editLog);
        Mockito.doNothing().when(spyEditLog).logAddGlobalFunction(Mockito.any(Function.class));
        Env.getCurrentEnv().setEditLog(spyEditLog);
        try (MockedStatic<FunctionUtil> mockedFunctionUtil = Mockito.mockStatic(FunctionUtil.class,
                Mockito.CALLS_REAL_METHODS)) {
            Function existingFunction = createJavaUdf(null, "rollback_global_fn", Type.INT);
            globalFunctionMgr.addFunction(existingFunction, false);
            Assertions.assertSame(existingFunction, globalFunctionMgr.getFunction(existingFunctionDesc));

            Mockito.clearInvocations(spyEditLog);
            Function failedFunction = createJavaUdf(null, "rollback_global_fn", Type.BIGINT);
            mockedFunctionUtil.when(() -> FunctionUtil.translateToNereidsThrows(
                    null, failedFunction)).thenThrow(new RuntimeException("global translate failed"));

            RuntimeException exception = Assertions.assertThrows(RuntimeException.class,
                    () -> globalFunctionMgr.addFunction(failedFunction, false));
            Assertions.assertEquals("global translate failed", exception.getMessage());
            Mockito.verify(spyEditLog, Mockito.never()).logAddGlobalFunction(Mockito.any(Function.class));
            Assertions.assertSame(existingFunction, globalFunctionMgr.getFunction(existingFunctionDesc));
            Assertions.assertThrows(AnalysisException.class, () -> globalFunctionMgr.getFunction(failedFunctionDesc));
            mockedFunctionUtil.verify(() -> FunctionUtil.removeFunctionImpl(
                    Mockito.eq(failedFunction), Mockito.eq(true), Mockito.any()));
        } finally {
            Env.getCurrentEnv().setEditLog(editLog);
            globalFunctionMgr.dropFunction(existingFunctionDesc, true);
            globalFunctionMgr.dropFunction(failedFunctionDesc, true);
        }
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
        Assertions.assertNotNull(db);

        // 2. create global function

        String createFuncStr
                = "create global alias function id_masking(bigint) with parameter(id) as concat(left(id,3),'****',right(id,4));";
        createFunction(createFuncStr, ctx);
        List<Function> functions = Env.getCurrentEnv().getGlobalFunctionMgr().getFunctions();
        Assertions.assertEquals(1, functions.size());

        String queryStr = "select id_masking(13888888888);";
        testFunctionQuery(ctx, queryStr, true);

        queryStr = "select id_masking(k1) from db2.tbl1";
        Assertions.assertTrue(containsIgnoreCase(dorisAssert.query(queryStr).explainQuery(),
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
            Assertions.assertEquals(0, requestCount.get());

            Config.enable_python_udf = false;
            assertCreateFunctionAnalysisException(ctx,
                    "create function disabled_udf_db.python_disabled(int) returns int properties("
                            + "'type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.10.2', "
                            + "'file'='" + url + "');",
                    "python_udf has been disabled.");
            Assertions.assertEquals(0, requestCount.get());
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
        Assertions.assertNotEquals(QueryState.MysqlStateType.ERR, ctx.getState().getStateType());
        Planner planner = stmtExecutor.planner();
        Assertions.assertEquals(1, planner.getFragments().size());
        PlanFragment fragment = planner.getFragments().get(0);
        Assertions.assertTrue(fragment.getPlanRoot() instanceof UnionNode);
        UnionNode unionNode = (UnionNode) fragment.getPlanRoot();
        List<List<Expr>> constExprLists = Deencapsulation.getField(unionNode, "materializedConstExprLists");
        Assertions.assertEquals(1, constExprLists.size());
        Assertions.assertEquals(1, constExprLists.get(0).size());
        if (isStringLiteral) {
            Assertions.assertTrue(constExprLists.get(0).get(0) instanceof StringLiteral);
        } else {
            Assertions.assertTrue(constExprLists.get(0).get(0) instanceof FunctionCallExpr);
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

    private static class ResolverFixture {
        final SystemInfoService system = Mockito.mock(SystemInfoService.class);
        @SuppressWarnings("unchecked")
        final GenericPool<BackendService.Client> pool = Mockito.mock(GenericPool.class);
        final BackendService.Client first = Mockito.mock(BackendService.Client.class);
        final BackendService.Client second = Mockito.mock(BackendService.Client.class);
        final Backend alternate = Mockito.mock(Backend.class);

        ResolverFixture() throws Exception {
            Backend primary = Mockito.mock(Backend.class);
            Mockito.when(primary.isAlive()).thenReturn(true);
            Mockito.when(primary.getHost()).thenReturn("first");
            Mockito.when(alternate.isAlive()).thenReturn(true);
            Mockito.when(alternate.getHost()).thenReturn("second");
            Mockito.when(system.getAllBackendIds(true)).thenReturn(ImmutableList.of(1L, 2L));
            // Respond in lookup order so the random shuffle cannot change which backend goes offline.
            Mockito.when(system.getBackend(Mockito.anyLong())).thenReturn(primary, alternate);
            Mockito.when(pool.borrowObject(Mockito.any(TNetworkAddress.class), Mockito.anyInt()))
                    .thenReturn(first, second);
        }

        List<String> resolve() throws Exception {
            return CreateFunctionCommand.getSpecificPythonPackageVersions(
                    "3.12", ImmutableList.of("six>=1"), system, pool);
        }
    }

    @Test
    public void testResolverRetriesTransportFailureAndServiceUnavailable() throws Exception {
        ResolverFixture transportFixture = new ResolverFixture();
        Mockito.when(transportFixture.first.getSpecificPythonPackageVersions(Mockito.any()))
                .thenThrow(new TTransportException("disconnected"));
        List<String> pins = ImmutableList.of("six==1.17.0");
        Mockito.when(transportFixture.second.getSpecificPythonPackageVersions(Mockito.any())).thenReturn(
                new TGetSpecificPythonPackageVersionsResponse()
                        .setStatus(new TStatus(TStatusCode.OK))
                        .setSpecificPackages(pins));
        Assertions.assertEquals(pins, transportFixture.resolve());
        Mockito.verify(transportFixture.pool).invalidateObject(Mockito.any(), Mockito.same(transportFixture.first));
        Mockito.verify(transportFixture.pool).returnObject(Mockito.any(), Mockito.same(transportFixture.second));
        Mockito.verify(transportFixture.pool, Mockito.times(2)).borrowObject(Mockito.any(), Mockito.anyInt());

        ResolverFixture busyFixture = new ResolverFixture();
        Mockito.when(busyFixture.first.getSpecificPythonPackageVersions(Mockito.any())).thenReturn(
                new TGetSpecificPythonPackageVersionsResponse()
                        .setStatus(new TStatus(TStatusCode.TOO_MANY_TASKS)));
        Mockito.when(busyFixture.second.getSpecificPythonPackageVersions(Mockito.any())).thenReturn(
                new TGetSpecificPythonPackageVersionsResponse()
                        .setStatus(new TStatus(TStatusCode.OK))
                        .setSpecificPackages(ImmutableList.of()));
        Assertions.assertEquals(ImmutableList.of(), busyFixture.resolve());
        Mockito.verify(busyFixture.pool).returnObject(Mockito.any(), Mockito.same(busyFixture.first));
        Mockito.verify(busyFixture.pool).returnObject(Mockito.any(), Mockito.same(busyFixture.second));
    }

    @Test
    public void testResolverDoesNotRetryNotInitializedOrConflict() throws Exception {
        for (TStatusCode code : new TStatusCode[]{TStatusCode.UNINITIALIZED, TStatusCode.INTERNAL_ERROR}) {
            ResolverFixture fixture = new ResolverFixture();
            Mockito.when(fixture.first.getSpecificPythonPackageVersions(Mockito.any())).thenReturn(
                    new TGetSpecificPythonPackageVersionsResponse().setStatus(new TStatus(code)));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class, fixture::resolve);
            Assertions.assertTrue(error.getMessage().contains("Failed to resolve Python packages"));
            Mockito.verify(fixture.pool).borrowObject(Mockito.any(), Mockito.anyInt());
            Mockito.verifyNoInteractions(fixture.second);
        }
    }

    @Test
    public void testCoreOnlyPackageDeclarationPersistsEmptySpecificList() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database core_only_pkg_db;");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("core_only_pkg_db");
        CreateFunctionCommand.PackageResolver saved = resolver;
        try {
            resolver = (version, packages) -> ImmutableList.of();
            createFunction("create function core_only_pkg_db.core_fn(int) returns int "
                    + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.12', "
                    + "'package'='[\"numpy==1.26.4\"]');", ctx);
            Function fn = findFunction(db, "core_fn");
            Assertions.assertEquals(ImmutableList.of("numpy==1.26.4"), fn.getPythonPackages());
            Assertions.assertTrue(fn.getResolvedPythonPackages().isEmpty());
            Assertions.assertTrue(FunctionToThriftConverter.toThrift(
                    fn, fn.getReturnType(), fn.getArgs(), new Boolean[]{true}).getPythonPackages().isEmpty());
        } finally {
            resolver = saved;
        }
    }

    @Test
    public void testResolverRetainsTransportCauseWhenAlternateGoesOffline() throws Exception {
        ResolverFixture fixture = new ResolverFixture();
        TTransportException cause = new TTransportException("first backend disconnected");
        Mockito.when(fixture.first.getSpecificPythonPackageVersions(Mockito.any())).thenThrow(cause);
        Mockito.when(fixture.alternate.isAlive()).thenReturn(false);
        AnalysisException error = Assertions.assertThrows(AnalysisException.class, fixture::resolve);
        Assertions.assertSame(cause, error.getCause());
        Assertions.assertTrue(error.getMessage().contains(cause.getMessage()));
        Mockito.verify(fixture.pool).borrowObject(Mockito.any(), Mockito.anyInt());
    }

    @Test
    public void testResolveOnlyOnCreate() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database package_once;");
        ctx.setDatabase("package_once");
        String ddl = "create function if not exists once_fn(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', "
                + "'runtime_version'='3.12', 'package'='[\"six>=1\"]');";
        String global = ddl.replace("create function", "create global function");
        createFunction(ddl, ctx);
        createFunction(global, ctx);
        CreateFunctionCommand.PackageResolver saved = resolver;
        try {
            resolver = (version, packages) -> {
                throw new org.apache.doris.common.AnalysisException("package conflict");
            };
            createFunction(ddl, ctx);
            createFunction(global, ctx);
            assertCreateFunctionAnalysisException(ctx, ddl.replace("if not exists ", ""), "package conflict");
            assertCreateFunctionAnalysisException(ctx, ddl.replace("once_fn", "conflict_fn"), "package conflict");
            resolver = null;
            try (MockedStatic<Env> env = Mockito.mockStatic(Env.class, Mockito.CALLS_REAL_METHODS)) {
                env.when(Env::getCurrentSystemInfo).thenReturn(Mockito.mock(SystemInfoService.class));
                assertCreateFunctionAnalysisException(ctx, ddl.replace("once_fn", "missing_fn"), "No alive backend");
            }
        } finally {
            resolver = saved;
        }
    }

    @Test
    public void testSkipPackageResolutionForExistingOuterFunction() throws Exception {
        ConnectContext ctx = UtFrameUtils.createDefaultCtx();
        createDatabase(ctx, "create database package_outer_db;");
        ctx.setDatabase("package_outer_db");
        Database db = Env.getCurrentInternalCatalog().getDbOrAnalysisException("package_outer_db");
        createFunction("create function expand_fn_outer(int) returns int "
                + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.12');", ctx);
        Function outer = findFunction(db, "expand_fn_outer");
        CreateFunctionCommand.PackageResolver saved = resolver;
        try {
            resolver = (version, packages) -> {
                throw new AssertionError("Unexpected package resolution for an existing outer function");
            };
            createFunction("create tables function if not exists expand_fn(int) returns array<int> "
                    + "properties('type'='PYTHON_UDF', 'symbol'='evaluate', 'runtime_version'='3.12', "
                    + "'package'='[\"six>=1\"]');", ctx);
        } finally {
            resolver = saved;
        }
        Assertions.assertSame(outer, findFunction(db, "expand_fn_outer"));
        Assertions.assertThrows(AnalysisException.class,
                () -> db.getFunction(searchDesc("package_outer_db", "expand_fn", Type.INT)));
    }

    private void createFunction(String sql, ConnectContext connectContext) throws Exception {
        NereidsParser nereidsParser = new NereidsParser();
        LogicalPlan parsed = nereidsParser.parseSingle(sql);
        StmtExecutor stmtExecutor = new StmtExecutor(connectContext, sql);
        connectContext.setStatementContext(new StatementContext());
        if (parsed instanceof CreateFunctionCommand) {
            if (resolver != null) {
                ((CreateFunctionCommand) parsed).setPackageResolverForTest(resolver);
            }
            ((CreateFunctionCommand) parsed).run(connectContext, stmtExecutor);
        }
    }

    private void assertCreateFunctionAnalysisException(ConnectContext ctx, String sql, String message) {
        Exception exception = Assertions.assertThrows(Exception.class, () -> createFunction(sql, ctx), sql);
        Assertions.assertTrue(exception.getMessage().contains(message),
                "Expected error to contain: " + message + ", actual: " + exception.getMessage());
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

    private Function createJavaUdf(String dbName, String functionName, Type... argTypes) throws AnalysisException {
        return ScalarFunction.createUdf(Function.BinaryType.JAVA_UDF, new FunctionName(dbName, functionName), argTypes,
                Type.INT, false, URI.create("file:///tmp/" + functionName + ".jar"), "evaluate", null, null);
    }

    private Function createJavaUdtf(String dbName, String functionName, Type... argTypes) throws AnalysisException {
        Function function = createJavaUdf(dbName, functionName, argTypes);
        function.setUDTFunction(true);
        return function;
    }

    private void assertSingleVariadicUdfBuilder(String dbName, String functionName) {
        Map<String, List<FunctionBuilder>> builders = Env.getCurrentEnv().getFunctionRegistry()
                .getName2UdfBuilders().get(dbName);
        Assertions.assertNotNull(builders);
        List<FunctionBuilder> functionBuilders = builders.get(functionName);
        Assertions.assertNotNull(functionBuilders);
        Assertions.assertEquals(1, functionBuilders.size());
        Assertions.assertTrue(((UdfBuilder) functionBuilders.get(0)).hasVarArguments());
    }

    private Function createOuterTableFunction(Function function) {
        Function outerFunction = function.clone();
        FunctionName name = outerFunction.getFunctionName();
        name.setFn(name.getFunction() + "_outer");
        return outerFunction;
    }

    private FunctionSearchDesc searchDesc(Function function) {
        return new FunctionSearchDesc(function.getFunctionName(), function.getArgs(), function.hasVarArgs());
    }

    private FunctionSearchDesc searchDesc(String dbName, String functionName, Type... argTypes) {
        return new FunctionSearchDesc(new FunctionName(dbName, functionName), argTypes, false);
    }
}
