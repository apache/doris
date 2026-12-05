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

package org.apache.doris.load.routineload;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.datasource.kafka.KafkaUtil;
import org.apache.doris.load.routineload.kafka.KafkaDataSourceProperties;
import org.apache.doris.load.routineload.kafka.KafkaProgress;
import org.apache.doris.load.routineload.kafka.KafkaRoutineLoadJob;
import org.apache.doris.nereids.trees.plans.commands.AlterRoutineLoadCommand;
import org.apache.doris.persist.AlterRoutineLoadJobOperationLog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.OriginStatement;
import org.apache.doris.transaction.GlobalTransactionMgrIface;
import org.apache.doris.transaction.TxnStateCallbackFactory;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.Optional;

public class KafkaPropertyValidationTest {
    private Map<String, String> alterKafkaProperty(String key, String value) throws UserException {
        KafkaDataSourceProperties data = new KafkaDataSourceProperties(Map.of("property." + key, value));
        data.setAlter(true);
        data.setTimezone("UTC");
        data.analyze();

        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "test_job", 1L, 2L,
                "127.0.0.1:9092", "test_topic", UserIdentity.ADMIN);
        Deencapsulation.setField(job, "state", RoutineLoadJob.JobState.PAUSED);
        AlterRoutineLoadCommand command = Mockito.mock(AlterRoutineLoadCommand.class);
        Mockito.when(command.getDataSourceProperties()).thenReturn(data);
        Mockito.when(command.getAnalyzedJobProperties()).thenReturn(Map.of());
        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
            job.modifyProperties(command);
        }
        return job.getConvertedCustomProperties();
    }

    @Test
    public void testDefaultBlacklist() {
        for (String key : List.of("sasl.kerberos.kinit.cmd", "plugin.library.paths")) {
            for (String suffix : List.of("", "\0suffix")) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> alterKafkaProperty(key + suffix, "unused"));
                Assertions.assertTrue(error.getMessage().contains("Kafka property '" + key + "'"));
            }
        }
    }

    @Test
    public void testCustomBlacklist() throws Exception {
        String[] previous = Config.routine_load_kafka_property_blacklist;
        try {
            Config.routine_load_kafka_property_blacklist = new String[] {"client.id"};
            Assertions.assertThrows(AnalysisException.class, () -> alterKafkaProperty("client.id", "unused"));
            for (String key : List.of("sasl.kerberos.kinit.cmd", "plugin.library.paths")) {
                Assertions.assertEquals("unused", alterKafkaProperty(key, "unused").get(key));
            }
        } finally {
            Config.routine_load_kafka_property_blacklist = previous;
        }
    }

    @Test
    public void testReloginIntervalIsPreserved() throws Exception {
        String interval = "sasl.kerberos.min.time.before.relogin";
        Assertions.assertEquals("60000", alterKafkaProperty(interval, "60000").get(interval));
    }

    @Test
    public void testMasterChecksEffectivePropertiesAfterImageAndAlterReplay() throws Exception {
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        Table table = Mockito.mock(Table.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        GlobalTransactionMgrIface txnMgr = Mockito.mock(GlobalTransactionMgrIface.class);
        TxnStateCallbackFactory callbacks = Mockito.mock(TxnStateCallbackFactory.class);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class);
                MockedStatic<KafkaUtil> kafka = Mockito.mockStatic(KafkaUtil.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            envStatic.when(Env::getCurrentGlobalTransactionMgr).thenReturn(txnMgr);
            Mockito.when(txnMgr.getCallbackFactory()).thenReturn(callbacks);
            envStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            Mockito.when(env.getCatalogMgr()).thenReturn(catalogMgr);
            Mockito.when(catalogMgr.getCatalog(InternalCatalog.INTERNAL_CATALOG_NAME)).thenReturn(catalog);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(env.getEditLog()).thenReturn(editLog);
            Mockito.when(catalog.getName()).thenReturn(InternalCatalog.INTERNAL_CATALOG_NAME);
            Mockito.doReturn(Optional.of(db)).when(catalog).getDb(1L);
            Mockito.doReturn(Optional.of(db)).when(catalog).getDb("test_db");
            Mockito.doReturn(db).when(catalog).getDbOrAnalysisException("test_db");
            Mockito.when(db.getId()).thenReturn(1L);
            Mockito.when(db.getName()).thenReturn("test_db");
            Mockito.doReturn(Optional.of(table)).when(db).getTable(2L);
            Mockito.doReturn(table).when(db).getTableOrAnalysisException("test_table");
            Mockito.when(table.getName()).thenReturn("test_table");

            String key = "plugin.library.paths";
            for (boolean fromCreate : List.of(true, false)) {
                KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "test_job", 1L, 2L,
                        "127.0.0.1:9092", "test_topic", UserIdentity.ADMIN);
                String sql = "CREATE ROUTINE LOAD test_db.test_job ON test_table COLUMNS(id) "
                        + "FROM KAFKA (\"kafka_broker_list\" = \"127.0.0.1:9092\", \"kafka_topic\" = \"test_topic\""
                        + (fromCreate ? ", \"property.plugin.library.paths\" = \"unused\"" : "") + ")";
                job.setOrigStmt(new OriginStatement(sql, 0));
                ((KafkaProgress) job.getProgress()).addPartitionOffset(Pair.of(0, 42L));
                RoutineLoadJob.JobState initialState = fromCreate ? RoutineLoadJob.JobState.RUNNING
                        : RoutineLoadJob.JobState.PAUSED;
                Deencapsulation.setField(job, "state", initialState);
                if (fromCreate) {
                    Deencapsulation.setField(job, "customProperties", Map.of(key, "unused"));
                }
                KafkaRoutineLoadJob restored = (KafkaRoutineLoadJob) GsonUtils.GSON.fromJson(
                        GsonUtils.GSON.toJson(job), RoutineLoadJob.class);
                Assertions.assertEquals(initialState, restored.getState());
                Assertions.assertEquals("id", restored.getColumnExprDescs().descs.get(0).getColumnName());

                if (!fromCreate) {
                    KafkaDataSourceProperties historical = new KafkaDataSourceProperties(Map.of("property." + key,
                            "unused"));
                    Deencapsulation.setField(historical, "customKafkaProperties", Map.of(key, "unused"));
                    restored.replayModifyProperties(new AlterRoutineLoadJobOperationLog(1L, Map.of(), historical));
                }
                restored.checkPropertiesAfterReplay();
                Assertions.assertEquals(RoutineLoadJob.JobState.CANCELLED, restored.getState());
                Assertions.assertTrue(restored.getStateReason().contains(key));
                KafkaProgress progress = (KafkaProgress) restored.getProgress();
                Assertions.assertEquals(Map.of(0, 42L), progress.getOffsetByPartition());
                Assertions.assertThrows(DdlException.class,
                        () -> restored.updateState(RoutineLoadJob.JobState.NEED_SCHEDULE, null, false));
            }
            kafka.verifyNoInteractions();
        }
    }
}
