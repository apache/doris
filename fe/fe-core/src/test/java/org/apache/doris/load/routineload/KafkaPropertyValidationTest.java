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
import org.apache.doris.common.InternalErrorCode;
import org.apache.doris.common.Pair;
import org.apache.doris.common.UserException;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.CatalogMgr;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.load.routineload.kafka.KafkaDataSourceProperties;
import org.apache.doris.nereids.trees.plans.commands.AlterRoutineLoadCommand;
import org.apache.doris.persist.AlterRoutineLoadJobOperationLog;
import org.apache.doris.persist.EditLog;
import org.apache.doris.qe.OriginStatement;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class KafkaPropertyValidationTest {
    private static final List<String> DEFAULT_BLOCKED_KEYS = ImmutableList.of(
            "sasl.kerberos.kinit.cmd", "sasl.kerberos.keytab", "plugin.library.paths", "ssl.engine.location");

    private Map<String, String> alterKafkaProperty(String key, String value) throws UserException {
        KafkaDataSourceProperties data = new KafkaDataSourceProperties(ImmutableMap.of("property." + key, value));
        data.setAlter(true);
        data.setTimezone("UTC");
        data.analyze();

        KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "test_job", 1L, 2L,
                "127.0.0.1:9092", "test_topic", UserIdentity.ADMIN);
        Deencapsulation.setField(job, "state", RoutineLoadJob.JobState.PAUSED);
        AlterRoutineLoadCommand command = Mockito.mock(AlterRoutineLoadCommand.class);
        Mockito.when(command.getDataSourceProperties()).thenReturn(data);
        Mockito.when(command.getAnalyzedJobProperties()).thenReturn(ImmutableMap.of());
        Env env = Mockito.mock(Env.class);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
            Mockito.when(env.getEditLog()).thenReturn(Mockito.mock(EditLog.class));
            job.modifyProperties(command);
        }
        return job.getConvertedCustomProperties();
    }

    @Test
    public void testDefaultBlacklist() throws Exception {
        for (String key : DEFAULT_BLOCKED_KEYS) {
            for (String suffix : ImmutableList.of("", "\0suffix")) {
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> alterKafkaProperty(key + suffix, "unused"));
                Assertions.assertTrue(error.getMessage().contains("Kafka property '" + key + "'"));
            }
        }
        String principal = "sasl.kerberos.principal";
        Assertions.assertEquals("client", alterKafkaProperty(principal, "client").get(principal));
    }

    @Test
    public void testCustomBlacklist() throws Exception {
        String[] previous = Config.routine_load_kafka_property_blacklist;
        try {
            Config.routine_load_kafka_property_blacklist = new String[] {"client.id"};
            Assertions.assertThrows(AnalysisException.class, () -> alterKafkaProperty("client.id", "unused"));
            for (String key : DEFAULT_BLOCKED_KEYS) {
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
    public void testRestoreJobWithBlockedProperty() throws Exception {
        Env env = Mockito.mock(Env.class);
        CatalogMgr catalogMgr = Mockito.mock(CatalogMgr.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database db = Mockito.mock(Database.class);
        Table table = Mockito.mock(Table.class);
        EditLog editLog = Mockito.mock(EditLog.class);
        try (MockedStatic<Env> envStatic = Mockito.mockStatic(Env.class)) {
            envStatic.when(Env::getCurrentEnv).thenReturn(env);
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
            for (boolean fromCreate : ImmutableList.of(true, false)) {
                KafkaRoutineLoadJob job = new KafkaRoutineLoadJob(1L, "test_job", 1L, 2L,
                        "127.0.0.1:9092", "test_topic", UserIdentity.ADMIN);
                String sql = "CREATE ROUTINE LOAD test_db.test_job ON test_table COLUMNS(id) "
                        + "FROM KAFKA (\"kafka_broker_list\" = \"127.0.0.1:9092\", \"kafka_topic\" = \"test_topic\""
                        + (fromCreate ? ", \"property.plugin.library.paths\" = \"unused\"" : "") + ")";
                job.setOrigStmt(new OriginStatement(sql, 0));
                ((KafkaProgress) job.getProgress()).addPartitionOffset(Pair.of(0, 42L));
                job.updateState(RoutineLoadJob.JobState.RUNNING, null, true);
                if (fromCreate) {
                    Deencapsulation.setField(job, "customProperties", ImmutableMap.of(key, "unused"));
                }
                ByteArrayOutputStream image = new ByteArrayOutputStream();
                job.write(new DataOutputStream(image));
                KafkaRoutineLoadJob restored = (KafkaRoutineLoadJob) RoutineLoadJob.read(
                        new DataInputStream(new ByteArrayInputStream(image.toByteArray())));
                Assertions.assertEquals(RoutineLoadJob.JobState.RUNNING, restored.getState());
                Assertions.assertEquals("id", restored.getColumnExprDescs().descs.get(0).getColumnName());

                if (!fromCreate) {
                    // The 4.2 job image omits the pause reason. Replay PAUSE before the historical ALTER.
                    restored.updateState(RoutineLoadJob.JobState.PAUSED,
                            new ErrorReason(InternalErrorCode.PARTITIONS_ERR, "previous pause"), true);
                    KafkaDataSourceProperties historical = new KafkaDataSourceProperties(
                            ImmutableMap.of("property." + key, "unused"));
                    Deencapsulation.setField(historical, "customKafkaProperties", ImmutableMap.of(key, "unused"));
                    restored.replayModifyProperties(
                            new AlterRoutineLoadJobOperationLog(1L, ImmutableMap.of(), historical));
                    Assertions.assertEquals(RoutineLoadJob.JobState.PAUSED, restored.getState());
                    Assertions.assertEquals("previous pause", restored.getPauseReason().getMsg());
                    restored.updateState(RoutineLoadJob.JobState.NEED_SCHEDULE, null, false);
                    Assertions.assertEquals(RoutineLoadJob.JobState.NEED_SCHEDULE, restored.getState());
                }
                Assertions.assertEquals("unused", restored.getCustomProperties().get("property." + key));
                KafkaProgress progress = (KafkaProgress) restored.getProgress();
                Assertions.assertEquals(ImmutableMap.of(0, 42L), progress.getOffsetByPartition());
            }
        }
    }
}
