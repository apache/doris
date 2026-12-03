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

package org.apache.doris.nereids.trees.plans.commands;

import org.apache.doris.analysis.AnalyzeProperties;
import org.apache.doris.backup.CatalogMocker;
import org.apache.doris.catalog.DatabaseIf;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.datasource.CatalogIf;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.info.PartitionNamesInfo;
import org.apache.doris.info.TableNameInfo;
import org.apache.doris.mysql.privilege.AccessControllerManager;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.parser.NereidsParser;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.statistics.AnalysisInfo;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import mockit.Expectations;
import mockit.Mocked;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public class AnalyzeTableCommandTest {
    private static final String internalCtl = InternalCatalog.INTERNAL_CATALOG_NAME;
    @Mocked
    private Env env;
    @Mocked
    private AccessControllerManager accessManager;
    @Mocked
    private ConnectContext ctx;

    @Test
    void testCheckAnalyzePrivilege() {
        new Expectations() {
            {
                Env.getCurrentEnv();
                minTimes = 0;
                result = env;

                env.getAccessManager();
                minTimes = 0;
                result = accessManager;

                accessManager.checkTblPriv(ctx, internalCtl, CatalogMocker.TEST_DB_NAME, CatalogMocker.TEST_TBL_NAME,
                        PrivPredicate.SELECT);
                minTimes = 0;
                result = true;

                accessManager.checkTblPriv(ctx, internalCtl, CatalogMocker.TEST_DB_NAME, CatalogMocker.TEST_TBL2_NAME,
                        PrivPredicate.SELECT);
                minTimes = 0;
                result = false;
            }
        };
        TableNameInfo tableNameInfo = new TableNameInfo(internalCtl,
                CatalogMocker.TEST_DB_NAME, CatalogMocker.TEST_TBL_NAME);
        PartitionNamesInfo partitionNamesInfo = new PartitionNamesInfo(false,
                ImmutableList.of(CatalogMocker.TEST_PARTITION1_NAME));
        AnalyzeTableCommand analyzeTableCommand = new AnalyzeTableCommand(tableNameInfo,
                partitionNamesInfo, ImmutableList.of("k1"), AnalyzeProperties.DEFAULT_PROP);
        // normal
        Assertions.assertDoesNotThrow(() -> analyzeTableCommand.checkAnalyzePrivilege(tableNameInfo));

        // no privilege
        TableNameInfo tableNameInfo2 = new TableNameInfo(internalCtl,
                CatalogMocker.TEST_DB_NAME, CatalogMocker.TEST_TBL2_NAME);
        Assertions.assertThrows(AnalysisException.class,
                () -> analyzeTableCommand.checkAnalyzePrivilege(tableNameInfo2),
                "ANALYZE command denied to user 'null'@'null' for table 'test_db: test_tbl2'");
    }

    @Test
    void testCollectHotValueDefaultAndOverride() {
        TableNameInfo tableNameInfo = new TableNameInfo(internalCtl,
                CatalogMocker.TEST_DB_NAME, CatalogMocker.TEST_TBL_NAME);

        AnalyzeTableCommand fullAnalyzeCommand = new AnalyzeTableCommand(tableNameInfo,
                null, null, new AnalyzeProperties(defaultAnalyzeProperties()));
        Assertions.assertFalse(fullAnalyzeCommand.getAnalyzeProperties().hasCollectHotValue());
        Assertions.assertEquals(AnalysisInfo.AnalysisMethod.FULL, fullAnalyzeCommand.getAnalysisMethod());

        Map<String, String> sampleProperties = defaultAnalyzeProperties();
        sampleProperties.put(AnalyzeProperties.PROPERTY_SAMPLE_ROWS, "100");
        AnalyzeTableCommand sampleAnalyzeCommand = new AnalyzeTableCommand(tableNameInfo,
                null, null, new AnalyzeProperties(sampleProperties));
        Assertions.assertFalse(sampleAnalyzeCommand.getAnalyzeProperties().hasCollectHotValue());
        Assertions.assertEquals(AnalysisInfo.AnalysisMethod.SAMPLE, sampleAnalyzeCommand.getAnalysisMethod());

        Map<String, String> forcedFullHotValueProperties = defaultAnalyzeProperties();
        forcedFullHotValueProperties.put(AnalyzeProperties.PROPERTY_COLLECT_HOT_VALUE, "true");
        AnalyzeTableCommand forcedFullHotValueCommand = new AnalyzeTableCommand(tableNameInfo,
                null, null, new AnalyzeProperties(forcedFullHotValueProperties));
        Assertions.assertTrue(forcedFullHotValueCommand.getAnalyzeProperties().collectHotValue());
    }

    @Test
    void testCollectHotValuePropertyValidation() {
        Map<String, String> properties = defaultAnalyzeProperties();
        properties.put(AnalyzeProperties.PROPERTY_COLLECT_HOT_VALUE, "invalid");
        AnalyzeProperties analyzeProperties = new AnalyzeProperties(properties);
        Assertions.assertThrows(AnalysisException.class, analyzeProperties::check);
    }

    @Test
    void testParseWithHotValue() {
        NereidsParser parser = new NereidsParser();
        LogicalPlan plan = parser.parseSingle("ANALYZE TABLE test_db.test_tbl WITH HOT VALUE");
        Assertions.assertTrue(plan instanceof AnalyzeTableCommand);
        AnalyzeTableCommand command = (AnalyzeTableCommand) plan;
        Assertions.assertTrue(command.getAnalyzeProperties().hasCollectHotValue());
        Assertions.assertTrue(command.getAnalyzeProperties().collectHotValue());
    }

    @Test
    void testSampleAnalyzeWithHotValueAccepted(@Mocked CatalogMgr catalogMgr, @Mocked CatalogIf catalog,
            @Mocked DatabaseIf database, @Mocked TableIf table) throws AnalysisException {
        // WITH HOT VALUE is accepted on a sample analyze: the flag only selects the hot value
        // template of a full analyze, while a sample analyze collects hot values depending on the
        // estimator it picks per column at execution time.
        new Expectations() {
            {
                ctx.getEnv();
                result = env;
                env.getCatalogMgr();
                result = catalogMgr;
                catalogMgr.getCatalogOrAnalysisException(internalCtl);
                result = catalog;
                catalog.getDbOrAnalysisException(CatalogMocker.TEST_DB_NAME);
                result = database;
                database.getTableOrAnalysisException(CatalogMocker.TEST_TBL_NAME);
                result = table;
                ConnectContext.get();
                result = ctx;
                Env.getCurrentEnv();
                result = env;
                env.getAccessManager();
                result = accessManager;
                accessManager.checkTblPriv(ctx, internalCtl, CatalogMocker.TEST_DB_NAME, CatalogMocker.TEST_TBL_NAME,
                        PrivPredicate.SELECT);
                result = true;
                table.getSchemaAllIndexes(false);
                result = ImmutableSet.of();
            }
        };

        NereidsParser parser = new NereidsParser();
        AnalyzeTableCommand command = (AnalyzeTableCommand) parser.parseSingle(
                "ANALYZE TABLE test_db.test_tbl WITH SAMPLE ROWS 100 WITH HOT VALUE");
        Assertions.assertDoesNotThrow(() -> command.validate(ctx));
        Assertions.assertTrue(command.getAnalyzeProperties().hasCollectHotValue());
        Assertions.assertEquals(AnalysisInfo.AnalysisMethod.SAMPLE, command.getAnalysisMethod());
    }

    @Test
    void testSampleAnalyzeDatabaseWithHotValueAccepted(@Mocked CatalogIf catalog, @Mocked DatabaseIf database)
            throws AnalysisException {
        // The rejection lived in the validate shared by both commands, so ANALYZE DATABASE accepts
        // the flag as well.
        new Expectations() {
            {
                Env.getCurrentEnv();
                result = env;
                env.getCurrentCatalog();
                result = catalog;
                catalog.getDbOrAnalysisException(CatalogMocker.TEST_DB_NAME);
                result = database;
            }
        };

        NereidsParser parser = new NereidsParser();
        AnalyzeDatabaseCommand command = (AnalyzeDatabaseCommand) parser.parseSingle(
                "ANALYZE DATABASE test_db WITH SAMPLE ROWS 100 WITH HOT VALUE");
        Assertions.assertDoesNotThrow(() -> command.validate(ctx));
        Assertions.assertEquals(AnalysisInfo.AnalysisMethod.SAMPLE, command.getAnalysisMethod());
    }

    private Map<String, String> defaultAnalyzeProperties() {
        Map<String, String> properties = new HashMap<>();
        properties.put(AnalyzeProperties.PROPERTY_SYNC, "false");
        properties.put(AnalyzeProperties.PROPERTY_ANALYSIS_TYPE, "FUNDAMENTALS");
        return properties;
    }
}
