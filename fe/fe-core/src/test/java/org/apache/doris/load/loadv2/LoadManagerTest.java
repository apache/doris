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

package org.apache.doris.load.loadv2;

import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Table;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.trees.expressions.And;
import org.apache.doris.nereids.trees.expressions.EqualTo;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.Like;
import org.apache.doris.nereids.trees.expressions.Or;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;

import com.google.common.collect.Lists;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public class LoadManagerTest {
    private LoadManager loadManager;
    private final String fieldName = "idToLoadJob";
    private UserIdentity userInfo = UserIdentity.createAnalyzedUserIdentWithIp("root", "localhost");
    private int oldStreamingLabelKeepMaxSecond;
    private int oldLabelNumThreshold;

    @BeforeEach
    public void setUp() throws Exception {
        oldStreamingLabelKeepMaxSecond = Config.streaming_label_keep_max_second;
        oldLabelNumThreshold = Config.label_num_threshold;
    }

    @AfterEach
    public void tearDown() throws Exception {
        Config.streaming_label_keep_max_second = oldStreamingLabelKeepMaxSecond;
        Config.label_num_threshold = oldLabelNumThreshold;
        File file = new File("./loadManagerTest");
        if (file.exists()) {
            file.delete();
        }
    }

    @Test
    public void testSerializationNormal() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        Table table = Mockito.mock(Table.class);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentEnvJournalVersion).thenReturn(FeMetaVersion.VERSION_CURRENT);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(database);
            Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(database);
            Mockito.when(database.getTableNullable(Mockito.anyLong())).thenReturn(table);
            Mockito.when(database.getTableOrMetaException(Mockito.anyLong())).thenReturn(table);
            Mockito.when(table.getName()).thenReturn("tablename");

            loadManager = new LoadManager(new LoadJobScheduler());
            LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, 1L, System.currentTimeMillis(), "", "", "", userInfo);
            Deencapsulation.invoke(loadManager, "addLoadJob", job1);

            File file = serializeToFile(loadManager);

            LoadManager newLoadManager = deserializeFromFile(file);

            Map<Long, LoadJob> loadJobs = Deencapsulation.getField(loadManager, fieldName);
            Map<Long, LoadJob> newLoadJobs = Deencapsulation.getField(newLoadManager, fieldName);
            Assertions.assertEquals(loadJobs, newLoadJobs);
        }
    }

    @Test
    public void testSerializationWithJobRemoved() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        Table table = Mockito.mock(Table.class);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentEnvJournalVersion).thenReturn(FeMetaVersion.VERSION_CURRENT);

            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(database);
            Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(database);
            Mockito.when(database.getTableNullable(Mockito.anyLong())).thenReturn(table);
            Mockito.when(database.getTableOrMetaException(Mockito.anyLong())).thenReturn(table);
            Mockito.when(table.getName()).thenReturn("tablename");

            loadManager = new LoadManager(new LoadJobScheduler());
            LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, 1L, System.currentTimeMillis(), "", "", "", userInfo);
            Deencapsulation.invoke(loadManager, "addLoadJob", job1);

            // make job1 don't serialize
            Config.streaming_label_keep_max_second = 1;
            Thread.sleep(2000);

            File file = serializeToFile(loadManager);

            LoadManager newLoadManager = deserializeFromFile(file);
            Map<Long, LoadJob> newLoadJobs = Deencapsulation.getField(newLoadManager, fieldName);

            Assertions.assertEquals(0, newLoadJobs.size());
        }
    }

    @Test
    public void testCleanOverLimitJobs() throws Exception {
        Env env = Mockito.mock(Env.class);
        InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
        Database database = Mockito.mock(Database.class);
        Table table = Mockito.mock(Table.class);

        try (MockedStatic<Env> envMockedStatic = Mockito.mockStatic(Env.class)) {
            envMockedStatic.when(Env::getCurrentEnv).thenReturn(env);
            envMockedStatic.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
            envMockedStatic.when(Env::getCurrentEnvJournalVersion).thenReturn(FeMetaVersion.VERSION_CURRENT);

            Mockito.when(env.getNextId()).thenReturn(1L, 2L);
            Mockito.when(env.getInternalCatalog()).thenReturn(catalog);
            Mockito.when(catalog.getDbNullable(Mockito.anyLong())).thenReturn(database);
            Mockito.when(catalog.getDbOrMetaException(Mockito.anyLong())).thenReturn(database);
            Mockito.when(database.getTableNullable(Mockito.anyLong())).thenReturn(table);
            Mockito.when(database.getTableOrMetaException(Mockito.anyLong())).thenReturn(table);
            Mockito.when(table.getName()).thenReturn("tablename");

            loadManager = new LoadManager(new LoadJobScheduler());
            LoadJob job1 = new InsertLoadJob("job1", 1L, 1L, 1L, System.currentTimeMillis(), "", "", "", userInfo);
            Thread.sleep(100);
            LoadJob job2 = new InsertLoadJob("job2", 1L, 1L, 1L, System.currentTimeMillis(), "", "", "", userInfo);
            Deencapsulation.invoke(loadManager, "addLoadJob", job2);
            Deencapsulation.invoke(loadManager, "addLoadJob", job1);
            Config.label_num_threshold = 1;
            loadManager.removeOverLimitLoadJob();
            Map<Long, LoadJob> idToJobs = Deencapsulation.getField(loadManager, fieldName);
            Map<Long, Map<String, List<LoadJob>>> dbIdToLabelToLoadJobs = Deencapsulation.getField(loadManager,
                    "dbIdToLabelToLoadJobs");
            Assertions.assertEquals(1, idToJobs.size());
            Assertions.assertEquals(1, dbIdToLabelToLoadJobs.size());
            LoadJob loadJob = idToJobs.get(job2.getId());
            Assertions.assertEquals("job2", loadJob.getLabel());
            Assertions.assertNotNull(dbIdToLabelToLoadJobs.get(1L).get("job2"));
        }
    }

    @Test
    public void testAddNeedCancelLoadJob() throws Exception {
        LoadJob pendingJob = new InsertLoadJob(1L, "pending_label", 1L);
        LoadJob finishedJob = new InsertLoadJob(1L, "finished_label", 2L);
        Deencapsulation.setField(finishedJob, "state", JobState.FINISHED);
        List<LoadJob> loadJobs = Lists.newArrayList(pendingJob, finishedJob);

        // CANCEL LOAD WHERE STATE = "PENDING": a single predicate leaves label null and
        // must not be treated as a compound predicate.
        Expression stateEqual = new EqualTo(new UnboundSlot(Lists.newArrayList("STATE")),
                new StringLiteral("PENDING"));
        List<LoadJob> matched = new ArrayList<>();
        LoadManager.addNeedCancelLoadJob(null, "PENDING", stateEqual, loadJobs, matched);
        Assertions.assertEquals(Lists.newArrayList(pendingJob), matched);

        Expression labelEqual = new EqualTo(new UnboundSlot(Lists.newArrayList("LABEL")),
                new StringLiteral("finished_label"));
        matched.clear();
        LoadManager.addNeedCancelLoadJob("finished_label", null, labelEqual, loadJobs, matched);
        Assertions.assertEquals(Lists.newArrayList(finishedJob), matched);

        Expression labelLike = new Like(new UnboundSlot(Lists.newArrayList("LABEL")),
                new StringLiteral("pending%"));
        matched.clear();
        LoadManager.addNeedCancelLoadJob("pending%", null, labelLike, loadJobs, matched);
        Assertions.assertEquals(Lists.newArrayList(pendingJob), matched);

        matched.clear();
        LoadManager.addNeedCancelLoadJob("finished_label", "PENDING",
                new And(labelEqual, stateEqual), loadJobs, matched);
        Assertions.assertTrue(matched.isEmpty());

        matched.clear();
        LoadManager.addNeedCancelLoadJob("finished_label", "PENDING",
                new Or(labelEqual, stateEqual), loadJobs, matched);
        Assertions.assertEquals(loadJobs, matched);
    }

    private File serializeToFile(LoadManager loadManager) throws Exception {
        File file = new File("./loadManagerTest");
        file.createNewFile();
        DataOutputStream dos = new DataOutputStream(new FileOutputStream(file));
        loadManager.write(dos);
        dos.flush();
        dos.close();
        return file;
    }

    private LoadManager deserializeFromFile(File file) throws Exception {
        DataInputStream dis = new DataInputStream(new FileInputStream(file));
        LoadManager loadManager = new LoadManager(new LoadJobScheduler());
        loadManager.readFields(dis);
        return loadManager;
    }
}
