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

package org.apache.doris.nereids.parser;

import org.apache.doris.analysis.AccessTestUtil;
import org.apache.doris.analysis.StatementBase;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Env;
import org.apache.doris.common.Pair;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.common.profile.Profile;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.ha.FrontendNodeType;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.trees.plans.commands.NeedAuditEncryption;
import org.apache.doris.nereids.trees.plans.commands.info.BaseViewInfo;
import org.apache.doris.nereids.util.SqlLiteralUtils;
import org.apache.doris.plugin.AuditEvent;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.MysqlConnectProcessor;
import org.apache.doris.qe.SqlModeHelper;
import org.apache.doris.qe.StmtExecutor;
import org.apache.doris.resource.workloadschedpolicy.WorkloadRuntimeStatusMgr;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import java.util.List;
import java.util.TreeMap;
import java.util.stream.Stream;

public class EncryptSQLTest extends ParserTestBase {

    ConnectContext ctx = ConnectContext.get();
    WorkloadRuntimeStatusMgr mgr = Env.getCurrentEnv().getWorkloadRuntimeStatusMgr();
    List<AuditEvent> auditEvents = Deencapsulation.getField(mgr, "queryAuditEventList");
    MysqlConnectProcessor processor = new MysqlConnectProcessor(ctx);
    Env env = AccessTestUtil.fetchAdminCatalog();

    @Test
    public void testEncryption() throws Exception {
        ctx.setDatabase("test");
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                (mock, context) -> {
                    Mockito.doReturn(false).when(mock).isForwardToMaster();
                    Mockito.doReturn(null).when(mock).getPendingCancelReason();
                    Profile profile = new Profile(false, 0, 0);
                    Deencapsulation.setField(mock, "profile", profile);
                    Mockito.doReturn(profile).when(mock).getProfile();
                    Mockito.doReturn(ctx).when(mock).getContext();
                    Mockito.doNothing().when(mock).execute();
                    Deencapsulation.setField(mock, "context", ctx);
                    if (context.arguments().size() >= 2
                            && context.arguments().get(1) instanceof StatementBase) {
                        Deencapsulation.setField(mock, "parsedStmt",
                                context.arguments().get(1));
                    }
                    if (ctx.getStatementContext() == null) {
                        ctx.setStatementContext(new StatementContext());
                    }
                })) {
            ctx.setEnv(env);
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            String sql = "EXPORT TABLE export_table TO \"s3://abc/aaa\" "
                    + "PROPERTIES("
                    + " \"format\" = \"csv\","
                    + " \"max_file_size\" = \"2048MB\""
                    + ")"
                    + "WITH s3 ("
                    + " \"s3.endpoint\" = \"cos.ap-beijing.myqcloud.com\","
                    + " \"s3.region\" = \"ap-beijing\","
                    + " \"s3.secret_key\" = \"abc\","
                    + " \"s3.access_key\" = \"abc\""
                    + ")";

            String res = "EXPORT TABLE export_table TO \"s3://abc/aaa\" "
                    + "PROPERTIES("
                    + " \"format\" = \"csv\","
                    + " \"max_file_size\" = \"2048MB\""
                    + ")"
                    + "WITH s3 ("
                    + " \"s3.endpoint\" = \"cos.ap-beijing.myqcloud.com\","
                    + " \"s3.region\" = \"ap-beijing\","
                    + " \"s3.secret_key\" = \"*XXX\","
                            + " \"s3.access_key\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "SELECT * FROM tbl "
                    + " INTO OUTFILE \"s3://abc/aaa\""
                    + " FORMAT AS ORC"
                    + " PROPERTIES ("
                    + " \"s3.endpoint\" = \"cos.ap-beijing.myqcloud.com\","
                    + " \"s3.region\" = \"ap-beijing\","
                    + " \"s3.secret_key\" = \"abc\","
                    + " \"s3.access_key\" = \"abc\""
                    + ")";

            res = "SELECT * FROM tbl "
                    + " INTO OUTFILE \"s3://abc/aaa\""
                    + " FORMAT AS ORC"
                    + " PROPERTIES ("
                    + " \"s3.endpoint\" = \"cos.ap-beijing.myqcloud.com\","
                    + " \"s3.region\" = \"ap-beijing\","
                    + " \"s3.secret_key\" = \"*XXX\","
                    + " \"s3.access_key\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "LOAD LABEL test_load_s3_orc_encrypt("
                    + " DATA INFILE(\"s3://abc/aaa\")"
                    + " INTO TABLE tbl"
                    + " FORMAT AS \"ORC\""
                    + ")"
                    + "WITH S3("
                    + " \"provider\" = \"S3\","
                    + " \"AWS_ENDPOINT\" = \"xxx\","
                    + " \"AWS_ACCESS_KEY\" = \"abc\","
                    + " \"AWS_SECRET_KEY\" = \"abc\","
                    + " \"AWS_REGION\" = \"ap-beijing\""
                    + ")";

            res = "LOAD LABEL test_load_s3_orc_encrypt("
                    + " DATA INFILE(\"s3://abc/aaa\")"
                    + " INTO TABLE tbl"
                    + " FORMAT AS \"ORC\""
                    + ")"
                    + "WITH S3("
                    + " \"provider\" = \"S3\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "CREATE CATALOG ctl "
                    + "PROPERTIES("
                    + " \"type\" = \"iceberg\","
                    + " \"iceberg.catalog.type\" = \"hadoop\","
                    + " \"warehouse\" = \"s3://bucket/dir/key\","
                    + " \"s3.endpoint\" = \"s3.us-east-1.amazonaws.com\","
                    + " \"s3.access_key\" = \"abc\","
                    + " \"s3.secret_key\" = \"abc\""
                    + ")";

            res = "CREATE CATALOG ctl "
                    + "PROPERTIES("
                    + " \"type\" = \"iceberg\","
                    + " \"iceberg.catalog.type\" = \"hadoop\","
                    + " \"warehouse\" = \"s3://bucket/dir/key\","
                    + " \"s3.endpoint\" = \"s3.us-east-1.amazonaws.com\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            // ALTER CATALOG sets the same secrets as CREATE CATALOG, so its audit text is masked the same way.
            sql = "ALTER CATALOG ctl SET PROPERTIES("
                    + " \"s3.endpoint\" = \"s3.us-east-1.amazonaws.com\","
                    + " \"password\" = \"abc\","
                    + " \"s3.secret_key\" = \"abc\""
                    + ")";

            res = "ALTER CATALOG ctl SET PROPERTIES("
                    + " \"s3.endpoint\" = \"s3.us-east-1.amazonaws.com\","
                    + " \"password\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "ALTER CATALOG ctl SET PROPERTIES("
                    + " \"password\" = \"😀😀😀😀😀😀😀secret\","
                    + " \"s3.secret_key\" = \"second-secret\","
                    + " \"comment\" = \"visible😀\")";
            res = "ALTER CATALOG ctl SET PROPERTIES("
                    + " \"password\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\","
                    + " \"comment\" = \"visible😀\")";
            parseAndCheck(sql, res);

            sql = "ALTER /* 😀😀😀😀😀😀😀😀 */ CATALOG ctl SET PROPERTIES("
                    + " \"comment\" = \"visible😀\","
                    + " \"password\" = \"first-secret\","
                    + " \"s3.secret_key\" = \"😀second-secret\")";
            res = "ALTER /* 😀😀😀😀😀😀😀😀 */ CATALOG ctl SET PROPERTIES("
                    + " \"comment\" = \"visible😀\","
                    + " \"password\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\")";
            parseAndCheck(sql, res);

            sql = "CREATE TABLE mysql_tbl("
                    + " k1 DATE,"
                    + " k2 INT,"
                    + " k3 SMALLINT,"
                    + " k4 VARCHAR(2048),"
                    + " k5 DATETIME"
                    + ") "
                    + "ENGINE=mysql "
                    + "PROPERTIES("
                    + " \"host\" = \"127.0.0.1\","
                    + " \"port\" = \"8234\","
                    + " \"user\" = \"abc\","
                    + " \"password\" = \"123\","
                    + " \"database\" = \"mysql_db\","
                    + " \"table\" = \"mysql_table\""
                    + ")";

            res = "CREATE TABLE mysql_tbl("
                    + " k1 DATE,"
                    + " k2 INT,"
                    + " k3 SMALLINT,"
                    + " k4 VARCHAR(2048),"
                    + " k5 DATETIME"
                    + ") "
                    + "ENGINE=mysql "
                    + "PROPERTIES("
                    + " \"host\" = \"127.0.0.1\","
                    + " \"port\" = \"8234\","
                    + " \"user\" = \"abc\","
                    + " \"password\" = \"*XXX\","
                    + " \"database\" = \"mysql_db\","
                    + " \"table\" = \"mysql_table\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "CREATE EXTERNAL TABLE broker_tbl("
                    + " k1 tinyint,"
                    + " k2 smallint,"
                    + " k3 int,"
                    + " k4 bigint) "
                    + "ENGINE=broker "
                    + "PROPERTIES("
                    + " \"broker_name\" = \"hdfs\","
                    + " \"path\" = \"hdfs://abc/qe/a.txt\""
                    + ") "
                    + "BROKER PROPERTIES("
                    + " \"username\" = \"root\","
                    + " \"password\" = \"123\""
                    + ")";

            res = "CREATE EXTERNAL TABLE broker_tbl("
                    + " k1 tinyint,"
                    + " k2 smallint,"
                    + " k3 int,"
                    + " k4 bigint) "
                    + "ENGINE=broker "
                    + "PROPERTIES("
                    + " \"broker_name\" = \"hdfs\","
                    + " \"path\" = \"hdfs://abc/qe/a.txt\""
                    + ") "
                    + "BROKER PROPERTIES("
                    + " \"username\" = \"root\","
                    + " \"password\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            // A valid bucket host exercises ordinary URI visibility rather than malformed-address masking.
            sql = "INSERT INTO test_s3load "
                    + "SELECT * FROM s3_tbl("
                    + " \"uri\" = \"s3://example-bucket/s3load_example.csv\","
                    + " \"format\" = \"csv\","
                    + " \"provider\" = \"OSS\","
                    + " \"s3.endpoint\" = \"oss-cn-hangzhou.aliyuncs.com\","
                    + " \"s3.region\" = \"oss-cn-hangzhou\","
                    + " \"s3.access_key\" = \"abc\","
                    + " \"s3.secret_key\" = \"abc\","
                    + " \"column_separator\" = \",\","
                    + " \"csv_schema\" = \"user_id:int;name:string;age:int\""
                    + ")";

            res = "INSERT INTO test_s3load "
                    + "SELECT * FROM s3_tbl("
                    + " \"uri\" = \"s3://example-bucket/s3load_example.csv\","
                    + " \"format\" = \"csv\","
                    + " \"provider\" = \"OSS\","
                    + " \"s3.endpoint\" = \"oss-cn-hangzhou.aliyuncs.com\","
                    + " \"s3.region\" = \"oss-cn-hangzhou\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\","
                    + " \"column_separator\" = \",\","
                    + " \"csv_schema\" = \"user_id:int;name:string;age:int\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "SELECT * FROM s3_tbl("
                    + " \"uri\" = \"s3://example-bucket/s3load_example.csv\","
                    + " \"format\" = \"csv\","
                    + " \"provider\" = \"OSS\","
                    + " \"s3.endpoint\" = \"oss-cn-hangzhou.aliyuncs.com\","
                    + " \"s3.region\" = \"oss-cn-hangzhou\","
                    + " \"s3.access_key\" = \"abc\","
                    + " \"s3.secret_key\" = \"abc\","
                    + " \"column_separator\" = \",\","
                    + " \"csv_schema\" = \"user_id:int;name:string;age:int\""
                    + ")";

            res = "SELECT * FROM s3_tbl("
                    + " \"uri\" = \"s3://example-bucket/s3load_example.csv\","
                    + " \"format\" = \"csv\","
                    + " \"provider\" = \"OSS\","
                    + " \"s3.endpoint\" = \"oss-cn-hangzhou.aliyuncs.com\","
                    + " \"s3.region\" = \"oss-cn-hangzhou\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\","
                    + " \"column_separator\" = \",\","
                    + " \"csv_schema\" = \"user_id:int;name:string;age:int\""
                    + ")";

            parseAndCheck(sql, res);

            sql = "SET LDAP_ADMIN_PASSWORD = PASSWORD('123456')";
            res = "SET LDAP_ADMIN_PASSWORD = PASSWORD('*XXX')";
            parseAndCheck(sql, res);

            sql = "SET PASSWORD FOR 'admin' = PASSWORD('123456')";
            res = "SET PASSWORD FOR 'admin' = PASSWORD('*XXX')";
            parseAndCheck(sql, res);

            // create s3 job
            sql = "CREATE JOB my_job"
                    + " ON STREAMING"
                    + " DO"
                    + " INSERT INTO test.`student`"
                    + " SELECT * FROM S3"
                    + " ("
                    + " \"uri\" = \"s3://bucketname/demo/*.csv\","
                    + " \"format\" = \"csv\","
                    + " \"column_separator\" = \",\","
                    + " \"s3.endpoint\" = \"s3.ap-southeast-1.amazonaws.com\","
                    + " \"s3.region\" = \"ap-southeast-1\","
                    + " \"s3.access_key\" = \"ak\","
                    + " \"s3.secret_key\" = \"abcdefg\""
                    + " );";

            res = "CREATE JOB my_job"
                    + " ON STREAMING"
                    + " DO"
                    + " INSERT INTO test.`student`"
                    + " SELECT * FROM S3"
                    + " ("
                    + " \"uri\" = \"s3://bucketname/demo/*.csv\","
                    + " \"format\" = \"csv\","
                    + " \"column_separator\" = \",\","
                    + " \"s3.endpoint\" = \"s3.ap-southeast-1.amazonaws.com\","
                    + " \"s3.region\" = \"ap-southeast-1\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\""
                    + " );";
            parseAndCheck(sql, res);

            // alter s3 job
            sql = "ALTER JOB my_job"
                    + " INSERT INTO test.`student`"
                    + " SELECT * FROM S3"
                    + " ("
                    + " \"uri\" = \"s3://bucketname/demo/*.csv\","
                    + " \"format\" = \"csv\","
                    + " \"column_separator\" = \",\","
                    + " \"s3.endpoint\" = \"s3.ap-southeast-1.amazonaws.com\","
                    + " \"s3.region\" = \"ap-southeast-1\","
                    + " \"s3.access_key\" = \"ak\","
                    + " \"s3.secret_key\" = \"abcdefg\""
                    + " );";

            res = "ALTER JOB my_job"
                    + " INSERT INTO test.`student`"
                    + " SELECT * FROM S3"
                    + " ("
                    + " \"uri\" = \"s3://bucketname/demo/*.csv\","
                    + " \"format\" = \"csv\","
                    + " \"column_separator\" = \",\","
                    + " \"s3.endpoint\" = \"s3.ap-southeast-1.amazonaws.com\","
                    + " \"s3.region\" = \"ap-southeast-1\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\""
                    + " );";
            parseAndCheck(sql, res);

            // create mysql job
            sql = "CREATE JOB my_mysql_job "
                    + "ON STREAMING "
                    + "FROM MYSQL ( "
                    + "\"jdbc_url\" = \"jdbc:mysql://127.0.0.1:3306\", "
                    + "\"driver_url\" = \"mysql-connector-j-8.4.0.jar\", "
                    + "\"driver_class\" = \"com.mysql.cj.jdbc.Driver\", "
                    + "\"user\" = \"root\", "
                    + "\"password\" = \"123456\", "
                    + "\"database\" = \"test_cdc_db\", "
                    + "\"include_tables\" = \"mysqltable\", "
                    + "\"offset\" = \"initial\" "
                    + ") "
                    + "TO DATABASE targetDB ( "
                    + "\"table.create.properties.replication_num\" = \"1\" "
                    + ")";

            // JDBC connection strings remain fully hidden even when a password is supplied separately.
            res = "CREATE JOB my_mysql_job "
                    + "ON STREAMING "
                    + "FROM MYSQL ( "
                    + "\"jdbc_url\" = \"*XXX\", "
                    + "\"driver_url\" = \"mysql-connector-j-8.4.0.jar\", "
                    + "\"driver_class\" = \"com.mysql.cj.jdbc.Driver\", "
                    + "\"user\" = \"root\", "
                    + "\"password\" = \"*XXX\", "
                    + "\"database\" = \"test_cdc_db\", "
                    + "\"include_tables\" = \"mysqltable\", "
                    + "\"offset\" = \"initial\" "
                    + ") "
                    + "TO DATABASE targetDB ( "
                    + "\"table.create.properties.replication_num\" = \"1\" "
                    + ")";
            parseAndCheck(sql, res);

            // alter mysql job
            sql = "ALTER JOB my_mysql_job "
                    + "FROM MYSQL ( "
                    + "\"jdbc_url\" = \"jdbc:mysql://127.0.0.1:3306\", "
                    + "\"driver_url\" = \"mysql-connector-j-8.4.0.jar\", "
                    + "\"driver_class\" = \"com.mysql.cj.jdbc.Driver\", "
                    + "\"user\" = \"mysql_job_priv\", "
                    + "\"password\" = \"test123\", "
                    + "\"database\" = \"test_cdc_db\", "
                    + "\"include_tables\" = \"mysqltable\", "
                    + "\"offset\" = \"latest\""
                    + ")"
                    + "TO DATABASE targetDB";

            res = "ALTER JOB my_mysql_job "
                    + "FROM MYSQL ( "
                    + "\"jdbc_url\" = \"*XXX\", "
                    + "\"driver_url\" = \"mysql-connector-j-8.4.0.jar\", "
                    + "\"driver_class\" = \"com.mysql.cj.jdbc.Driver\", "
                    + "\"user\" = \"mysql_job_priv\", "
                    + "\"password\" = \"*XXX\", "
                    + "\"database\" = \"test_cdc_db\", "
                    + "\"include_tables\" = \"mysqltable\", "
                    + "\"offset\" = \"latest\""
                    + ")"
                    + "TO DATABASE targetDB";
            parseAndCheck(sql, res);

            sql = "selected * from tbl";
            res = "Syntax Error";
            parseAndCheck(sql, res);
        }

        // Test real StmtExecutor execution (outside mockConstruction)
        // Set feType to MASTER so shouldForwardToMaster() returns false
        FrontendNodeType origFeType = Deencapsulation.getField(
                Env.getCurrentEnv(), "feType");
        Deencapsulation.setField(Env.getCurrentEnv(), "feType",
                FrontendNodeType.MASTER);
        // Override spy catalog so "test" db is not found
        InternalCatalog internalCatalog = env.getInternalCatalog();
        Mockito.doReturn(null).when(internalCatalog)
                .getDbNullable("test");
        try {
            String sql = "select * from tbl";
            String res = "select * from tbl";
            processor.executeQuery(sql);
            AuditEvent event = auditEvents.get(auditEvents.size() - 1);
            Assertions.assertEquals(res, event.stmt);
            String errorMsg = "errCode = 2, detailMessage = "
                    + "Database [test] does not exist.";
            Assertions.assertTrue(event.errorMessage.contains(errorMsg),
                    "Expected errorMessage to contain '"
                    + errorMsg + "' but was: '"
                    + event.errorMessage + "'");
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "feType",
                    origFeType);
        }
    }

    @Test
    public void testCreateUserPasswordMasking() throws Exception {
        ctx.setDatabase("test");
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                (mock, context) -> {
                    Mockito.doReturn(false).when(mock).isForwardToMaster();
                    Mockito.doReturn(null).when(mock).getPendingCancelReason();
                    Profile profile = new Profile(false, 0, 0);
                    Deencapsulation.setField(mock, "profile", profile);
                    Mockito.doReturn(profile).when(mock).getProfile();
                    Mockito.doReturn(ctx).when(mock).getContext();
                    Mockito.doNothing().when(mock).execute();
                    Deencapsulation.setField(mock, "context", ctx);
                    if (context.arguments().size() >= 2
                            && context.arguments().get(1) instanceof StatementBase) {
                        Deencapsulation.setField(mock, "parsedStmt",
                                context.arguments().get(1));
                    }
                    if (ctx.getStatementContext() == null) {
                        ctx.setStatementContext(new StatementContext());
                    }
                })) {
            ctx.setEnv(env);
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            // testing for https://github.com/apache/doris/issues/62140
            String sql = "CREATE USER 'test_user62140'@'%' IDENTIFIED BY '123456'";
            String res = "CREATE USER 'test_user62140'@'%' IDENTIFIED BY '*XXX'";
            parseAndCheck(sql, res);
        }
    }

    @Test
    public void testAlterUserPasswordMasking() throws Exception {
        ctx.setDatabase("test");
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                (mock, context) -> {
                    Mockito.doReturn(false).when(mock).isForwardToMaster();
                    Mockito.doReturn(null).when(mock).getPendingCancelReason();
                    Profile profile = new Profile(false, 0, 0);
                    Deencapsulation.setField(mock, "profile", profile);
                    Mockito.doReturn(profile).when(mock).getProfile();
                    Mockito.doReturn(ctx).when(mock).getContext();
                    Mockito.doNothing().when(mock).execute();
                    Deencapsulation.setField(mock, "context", ctx);
                    if (context.arguments().size() >= 2
                            && context.arguments().get(1) instanceof StatementBase) {
                        Deencapsulation.setField(mock, "parsedStmt",
                                context.arguments().get(1));
                    }
                    if (ctx.getStatementContext() == null) {
                        ctx.setStatementContext(new StatementContext());
                    }
                })) {
            ctx.setEnv(env);
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            // testing for https://github.com/apache/doris/issues/62140
            String sql = "ALTER USER 'test_user62140'@'%' IDENTIFIED BY '123456'";
            String res = "ALTER USER 'test_user62140'@'%' IDENTIFIED BY '*XXX'";
            parseAndCheck(sql, res);
        }
    }

    @Test
    public void testTableValuedFunctionPropertiesMasking() throws Exception {
        ctx.setDatabase("test");
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                (mock, context) -> {
                    Mockito.doReturn(false).when(mock).isForwardToMaster();
                    Mockito.doReturn(null).when(mock).getPendingCancelReason();
                    Profile profile = new Profile(false, 0, 0);
                    Deencapsulation.setField(mock, "profile", profile);
                    Mockito.doReturn(profile).when(mock).getProfile();
                    Mockito.doReturn(ctx).when(mock).getContext();
                    Mockito.doNothing().when(mock).execute();
                    Deencapsulation.setField(mock, "context", ctx);
                    if (context.arguments().size() >= 2
                            && context.arguments().get(1) instanceof StatementBase) {
                        Deencapsulation.setField(mock, "parsedStmt",
                                context.arguments().get(1));
                    }
                    if (ctx.getStatementContext() == null) {
                        ctx.setStatementContext(new StatementContext());
                    }
                })) {
            ctx.setEnv(env);
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            // Wherever a statement reads or writes a table-valued function, its properties are masked: read by a
            // CTAS, an UPDATE, a DELETE or a MERGE, in a CTE or in a subquery, written by INSERT INTO, or explained.
            // A CTAS into an internal table gets the olap engine when it runs, before it is audited; the statements
            // do not run here, so the CTAS names its engine.
            String tvf = "s3(\"uri\" = \"s3://example-bucket/tvf.csv\", \"format\" = \"csv\","
                    + " \"s3.access_key\" = \"abc\", \"s3.secret_key\" = \"abc\")";
            String maskedTvf = "s3(\"uri\" = \"s3://example-bucket/tvf.csv\", \"format\" = \"csv\","
                    + " \"s3.access_key\" = \"*XXX\", \"s3.secret_key\" = \"*XXX\")";
            List<String> statements = ImmutableList.of(
                    "CREATE TABLE ctas_tvf ENGINE = olap AS SELECT * FROM %s",
                    "CREATE TABLE ctas_tvf ENGINE = olap AS WITH c AS (SELECT * FROM %s) SELECT * FROM c",
                    "INSERT INTO test_s3load WITH c AS (SELECT * FROM %s) SELECT * FROM c",
                    "WITH c AS (SELECT * FROM %s) INSERT INTO test_s3load SELECT * FROM c",
                    "INSERT OVERWRITE TABLE test_s3load WITH c AS (SELECT * FROM %s) SELECT * FROM c",
                    "INSERT INTO test_s3load SELECT * FROM tbl WHERE k1 IN (SELECT k1 FROM %s)",
                    "WITH c AS (SELECT * FROM %s) SELECT * FROM c",
                    "SELECT * FROM tbl WHERE k1 IN (SELECT k1 FROM %s)",
                    "UPDATE tbl SET v1 = s.v1 FROM %s s WHERE tbl.k1 = s.k1",
                    "UPDATE tbl SET v1 = (SELECT max(v1) FROM %s) WHERE k1 = 1",
                    "DELETE FROM tbl USING %s s WHERE tbl.k1 = s.k1",
                    "DELETE FROM tbl WHERE k1 IN (SELECT k1 FROM %s)",
                    "MERGE INTO tbl USING %s s ON tbl.k1 = s.k1 WHEN MATCHED THEN DELETE",
                    "INSERT INTO %s SELECT * FROM tbl",
                    "EXPLAIN SELECT * FROM %s",
                    "EXPLAIN INSERT INTO test_s3load SELECT * FROM %s");
            Assertions.assertAll(statements.stream().map(statement -> () -> parseAndCheck(
                    String.format(statement, tvf), String.format(statement, maskedTvf))));

            // A CTAS that reads no table-valued function is logged as written, its properties not printed anew
            String sql = "CREATE TABLE ctas_tbl ENGINE = olap PROPERTIES ('replication_num' = '1')"
                    + " AS SELECT * FROM tbl";
            parseAndCheck(sql, sql);
        }
    }

    @Test
    public void testEncryptionAfterSupplementaryCharacters() throws Exception {
        ctx.setDatabase("test");
        try (MockedConstruction<StmtExecutor> ignored = Mockito.mockConstruction(StmtExecutor.class,
                Mockito.withSettings().defaultAnswer(Mockito.CALLS_REAL_METHODS),
                (mock, context) -> {
                    Mockito.doReturn(false).when(mock).isForwardToMaster();
                    Mockito.doReturn(null).when(mock).getPendingCancelReason();
                    Profile profile = new Profile(false, 0, 0);
                    Deencapsulation.setField(mock, "profile", profile);
                    Mockito.doReturn(profile).when(mock).getProfile();
                    Mockito.doReturn(ctx).when(mock).getContext();
                    Mockito.doNothing().when(mock).execute();
                    Deencapsulation.setField(mock, "context", ctx);
                    if (context.arguments().size() >= 2
                            && context.arguments().get(1) instanceof StatementBase) {
                        Deencapsulation.setField(mock, "parsedStmt",
                                context.arguments().get(1));
                    }
                    if (ctx.getStatementContext() == null) {
                        ctx.setStatementContext(new StatementContext());
                    }
                })) {
            ctx.setEnv(env);
            ctx.setCurrentUserIdentity(UserIdentity.ROOT);
            // The parser counts a supplementary character such as an emoji as one character, while
            // the Java string of the SQL counts it as two.
            String sql = "CREATE CATALOG ctl "
                    + "PROPERTIES("
                    + " \"type\" = \"iceberg\","
                    + " \"iceberg.catalog.type\" = \"hadoop\","
                    + " \"warehouse\" = \"s3://bucket/dir/key\","
                    + " \"s3.access_key\" = \"abc\","
                    + " \"s3.secret_key\" = \"😀😀😀😀😀😀😀secret\""
                    + ")";
            String res = "CREATE CATALOG ctl "
                    + "PROPERTIES("
                    + " \"type\" = \"iceberg\","
                    + " \"iceberg.catalog.type\" = \"hadoop\","
                    + " \"warehouse\" = \"s3://bucket/dir/key\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "CREATE CATALOG ctl COMMENT \"😀😀😀😀😀😀😀😀\" "
                    + "PROPERTIES("
                    + " \"type\" = \"iceberg\","
                    + " \"iceberg.catalog.type\" = \"hadoop\","
                    + " \"warehouse\" = \"s3://bucket/😀/key\","
                    + " \"s3.access_key\" = \"abc\","
                    + " \"s3.secret_key\" = \"abc\""
                    + ")";
            res = "CREATE CATALOG ctl COMMENT \"😀😀😀😀😀😀😀😀\" "
                    + "PROPERTIES("
                    + " \"type\" = \"iceberg\","
                    + " \"iceberg.catalog.type\" = \"hadoop\","
                    + " \"warehouse\" = \"s3://bucket/😀/key\","
                    + " \"s3.access_key\" = \"*XXX\","
                    + " \"s3.secret_key\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "CREATE EXTERNAL TABLE broker_tbl("
                    + " k1 tinyint) "
                    + "ENGINE=broker "
                    + "PROPERTIES("
                    + " \"broker_name\" = \"hdfs\","
                    + " \"path\" = \"hdfs://abc/😀😀😀😀😀😀😀😀/a.txt\""
                    + ") "
                    + "BROKER PROPERTIES("
                    + " \"username\" = \"root\","
                    + " \"password\" = \"123\""
                    + ")";
            res = "CREATE EXTERNAL TABLE broker_tbl("
                    + " k1 tinyint) "
                    + "ENGINE=broker "
                    + "PROPERTIES("
                    + " \"broker_name\" = \"hdfs\","
                    + " \"path\" = \"hdfs://abc/😀😀😀😀😀😀😀😀/a.txt\""
                    + ") "
                    + "BROKER PROPERTIES("
                    + " \"username\" = \"root\","
                    + " \"password\" = \"*XXX\""
                    + ")";
            parseAndCheck(sql, res);

            sql = "SET PASSWORD FOR '😀😀😀😀😀😀😀😀😀' = PASSWORD('123456')";
            res = "SET PASSWORD FOR '😀😀😀😀😀😀😀😀😀' = PASSWORD('*XXX')";
            parseAndCheck(sql, res);
        }
    }

    private void parseAndCheck(String sql, String expected) throws Exception {
        processor.executeQuery(sql);
        AuditEvent event = auditEvents.get(auditEvents.size() - 1);
        Assertions.assertEquals(expected, event.stmt);
    }

    @Test
    public void testLogMaskingPreservesPropertyFormatting() {
        String sql = "/* 😀 catalog */\r\nCREATE CATALOG log_format PROPERTIES (\r\n"
                + "\t'type' = 'jdbc', -- keep this comment\r\n"
                + "\t' JDBC.PASSWORD ' /* value */ = 'synthetic\\'password',\r\n"
                + "\t\"jdbc.user\" = \"reader\",\r\n"
                + "\t\"s3.access_key\" = \"synthetic-access-key\",\r\n"
                + "\t\"s3.secret_key\" = \"synthetic-secret-key\"\r\n);";
        String expected = sql.replace("'synthetic\\'password'", "'*XXX'")
                .replace("synthetic-access-key", "*XXX").replace("synthetic-secret-key", "*XXX");
        assertLogMasking(sql, expected);
    }

    @Test
    public void testLogMaskingPreservesHiddenPropertyLayout() {
        String sql = "CREATE CATALOG log_hidden PROPERTIES (\n"
                + "  'type' = 'hms',\n"
                + "  'AWS_ENDPOINT' /* keep */ = 'synthetic-endpoint',\n"
                + "  'AWS_TOKEN' = 'synthetic-token',\n"
                + "  'fluss.lake.paimon.fs.password' = 'synthetic-password'\n)";
        String expected = sql.replace("synthetic-endpoint", "*XXX").replace("synthetic-token", "*XXX")
                .replace("synthetic-password", "*XXX");
        assertLogMasking(sql, expected);
    }

    @Test
    public void testLogPasswordMaskingWithSupplementaryCharacters() {
        String sql = "/* 😀 */\nCREATE USER 'log_user'@'%'\nIDENTIFIED BY 'synthetic-😀-password';";
        assertLogMasking(sql, sql.replace("synthetic-😀-password", "*XXX"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"ASCII", "中文", "😀😀😀😀😀😀😀😀"})
    public void testPasswordMaskingUsesUtf16OffsetsInBothModes(String prefix) {
        for (String password : new String[] {"demo42", "synthetic-😀-password"}) {
            String sql = "/* " + prefix + " */ CREATE USER 'unicode_log_user' IDENTIFIED BY '" + password + "'";
            String expected = sql.replace("'" + password + "'", "'*XXX'");
            NeedAuditEncryption plan = (NeedAuditEncryption) new NereidsParser().parseSingle(sql);
            Assertions.assertEquals(expected, plan.geneEncryptionSQL(sql));
            Assertions.assertEquals(expected, NeedAuditEncryption.maskSql(sql, false));
            Assertions.assertEquals(expected, NeedAuditEncryption.maskSql(sql, true));
        }
    }

    @Test
    public void testAuditPropertyMaskingKeepsExistingFormattingWithUnicode() {
        String sql = "/* 😀😀 */ CREATE CATALOG unicode_catalog PROPERTIES (\n"
                + "  'type' = 'hms',\n"
                + "  'AWS_ENDPOINT' = 'synthetic-endpoint',\n"
                + "  's3.secret_key' = 'synthetic-😀-secret',\n"
                + "  'comment' = 'keep-😀'\n)";
        String expectedAudit = "/* 😀😀 */ CREATE CATALOG unicode_catalog PROPERTIES (\n"
                + "  \"type\" = \"hms\", \"s3.secret_key\" = \"*XXX\", \"comment\" = \"keep-😀\"\n)";
        NeedAuditEncryption plan = (NeedAuditEncryption) new NereidsParser().parseSingle(sql);
        Assertions.assertEquals(expectedAudit, plan.geneEncryptionSQL(sql));
        Assertions.assertEquals(expectedAudit, NeedAuditEncryption.maskSql(sql, false));
        String expectedLog = sql.replace("'synthetic-endpoint'", "'*XXX'")
                .replace("'synthetic-😀-secret'", "'*XXX'");
        Assertions.assertEquals(expectedLog, NeedAuditEncryption.maskSql(sql, true));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testEncryptionParserReturnsCodePointRanges(boolean preserveFormatting) {
        String first = "'uri' = 's3://bucket/😀.csv', 'format' = 'csv', 's3.secret_key' = 'first-😀-secret'";
        String second = "'uri' = 's3://bucket/other.csv', 'format' = 'csv', 's3.secret_key' = 'second-secret'";
        String sql = "/* 😀😀 */ SELECT * FROM S3(" + first + ")\nUNION ALL /* 😀 */ SELECT * FROM S3("
                + second + ") /* keep-😀 */";
        TreeMap<Pair<Integer, Integer>, String> replacements = new TreeMap<>(new Pair.PairComparator<>());
        new NereidsParser().parseForEncryption(sql, replacements, preserveFormatting);
        Assertions.assertEquals(2, replacements.size());
        Pair<Integer, Integer> firstRange = replacements.firstKey();
        Pair<Integer, Integer> secondRange = replacements.lastKey();
        // The ranges count a supplementary character once, as the parser does; rewriteSql converts them
        Assertions.assertEquals(preserveFormatting ? "'first-😀-secret'" : first, sql.substring(
                sql.offsetByCodePoints(0, firstRange.first), sql.offsetByCodePoints(0, firstRange.second + 1)));
        Assertions.assertEquals(preserveFormatting ? "'second-secret'" : second, sql.substring(
                sql.offsetByCodePoints(0, secondRange.first), sql.offsetByCodePoints(0, secondRange.second + 1)));
        String expected;
        if (preserveFormatting) {
            expected = sql.replace("'first-😀-secret'", "'*XXX'").replace("'second-secret'", "'*XXX'");
        } else {
            expected = sql.replace(first,
                    "\"uri\" = \"s3://bucket/😀.csv\", \"format\" = \"csv\", \"s3.secret_key\" = \"*XXX\"")
                    .replace(second,
                            "\"uri\" = \"s3://bucket/other.csv\", \"format\" = \"csv\", \"s3.secret_key\" = \"*XXX\"");
        }
        Assertions.assertEquals(expected, BaseViewInfo.rewriteSql(replacements, sql));
        Assertions.assertEquals(expected, NeedAuditEncryption.maskSql(sql, preserveFormatting));
    }

    private static Stream<Arguments> logPropertyValues() {
        return Stream.of(
                Arguments.of("driver_url", "https://example.invalid/driver.jar?token=fixture-token&mode=read",
                        "https://example.invalid/driver.jar?token=*XXX&mode=read"),
                Arguments.of("uri", "https://reader:fixture-password@example.invalid/path?region=east",
                        "https://example.invalid/path?region=east"),
                Arguments.of("comment", "https://example.invalid/path?%74oken=fixture-token&mode=read",
                        "https://example.invalid/path?%74oken=*XXX&mode=read"),
                Arguments.of("endpoint", "https://example.invalid/path?X-Amz-Signature=fixture-signature", "*XXX"),
                Arguments.of("uri", "https://example.invalid/path?sig=fixture-sas&se=2030", "*XXX"),
                Arguments.of("custom", "jdbc:fixture://example.invalid/db;password=fixture-password", "*XXX"),
                Arguments.of("uri", "https://example.invalid/path?token=%GG", "*XXX"),
                Arguments.of("warehouse", "abfss://container@account.dfs.core.windows.net/path?token=fixture-token",
                        "abfss://container@account.dfs.core.windows.net/path?token=*XXX"),
                Arguments.of("uri", "https://example.invalid/path?mode=read", "https://example.invalid/path?mode=read"),
                Arguments.of("comment", "keep\\path and \"quotes\"", "keep\\path and \"quotes\""));
    }

    @ParameterizedTest
    @MethodSource("logPropertyValues")
    public void testLogMaskingUsesValuePolicy(String key, String value, String redacted) {
        long originalMode = ctx.getSessionVariable().getSqlMode();
        try {
            for (boolean noBackslashEscapes : List.of(false, true)) {
                ctx.getSessionVariable().setSqlMode(noBackslashEscapes
                        ? originalMode | SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES
                        : originalMode & ~SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
                for (String prefix : List.of("/* layout */", "/* 😀😀 layout */")) {
                    for (String command : List.of("CREATE CATALOG masked_catalog PROPERTIES",
                            "ALTER CATALOG masked_catalog SET PROPERTIES")) {
                        String beforeValue = prefix + "\r\n" + command + " (\n\t'" + key + "' /* keep */ = ";
                        String suffix = ",\n\t'untouched' = 'plain-value'\n);";
                        String sql = beforeValue + SqlLiteralUtils.quoteStringLiteral(value) + suffix;
                        String expected = beforeValue + SqlLiteralUtils.quoteStringLiteral(redacted) + suffix;
                        Assertions.assertEquals(expected, NeedAuditEncryption.maskSql(sql, true));
                    }
                }
            }
        } finally {
            ctx.getSessionVariable().setSqlMode(originalMode);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testLogUrlMaskingPreservesSingleQuotesAndUntouchedEscapes(boolean noBackslashEscapes) {
        long originalMode = ctx.getSessionVariable().getSqlMode();
        try {
            ctx.getSessionVariable().setSqlMode(noBackslashEscapes
                    ? originalMode | SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES
                    : originalMode & ~SqlModeHelper.MODE_NO_BACKSLASH_ESCAPES);
            String sql = "/* 😀 */\r\nALTER CATALOG masked_catalog SET PROPERTIES (\n"
                    + "  'driver_url' /* download */ = 'https://example.invalid/it''s.jar?token=fixture-token&mode=read',\n"
                    + "  'uri' = 'https://reader:fixture-userinfo@example.invalid/data?token=second-token',\n"
                    + "  'comment' = 'keep\\path and doubled ''quote'''\n)";
            String expected = sql.replace("token=fixture-token", "token=*XXX")
                    .replace("reader:fixture-userinfo@", "").replace("token=second-token", "token=*XXX");
            Assertions.assertEquals(expected, NeedAuditEncryption.maskSql(sql, true));
        } finally {
            ctx.getSessionVariable().setSqlMode(originalMode);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"CREATE VIEW", "CREATE OR REPLACE VIEW", "ALTER VIEW"})
    public void testViewQueryMaskingPreservesFormatting(String command) {
        String sql = "/* 😀 view */\n" + command + " sample_db.mask_view AS\n"
                + "WITH src AS (SELECT * FROM S3(\n"
                + " 'uri' = 's3://fixture/data.csv', -- keep layout\n"
                + " 'format' = 'csv', 's3.secret_key' = 'fixture-view-secret-😀'))\n"
                + "SELECT * FROM src";
        Assertions.assertEquals(sql.replace("fixture-view-secret-😀", "*XXX"),
                NeedAuditEncryption.maskSql(sql, true));
        String normalized = NeedAuditEncryption.maskSql(sql, false);
        Assertions.assertFalse(normalized.contains("fixture-view-secret-😀"));
        Assertions.assertTrue(normalized.contains("*XXX"));
    }

    @Test
    public void testViewWithoutCredentialsKeepsItsSql() {
        for (String sql : List.of("CREATE VIEW sample_db.v AS SELECT 1",
                "ALTER VIEW sample_db.v AS SELECT 2", "ALTER VIEW sample_db.v MODIFY COMMENT 'plain comment'")) {
            Assertions.assertEquals(sql, NeedAuditEncryption.maskSql(sql, true));
        }
    }

    private void assertLogMasking(String sql, String expected) {
        Assertions.assertEquals(expected, NeedAuditEncryption.maskSql(sql, true));
    }
}
