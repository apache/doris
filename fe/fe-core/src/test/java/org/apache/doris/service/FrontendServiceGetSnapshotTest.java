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

package org.apache.doris.service;

import org.apache.doris.backup.BackupHandler;
import org.apache.doris.backup.Snapshot;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.Env;
import org.apache.doris.datasource.InternalCatalog;
import org.apache.doris.thrift.TGetSnapshotRequest;
import org.apache.doris.thrift.TGetSnapshotResult;
import org.apache.doris.thrift.TSnapshotType;
import org.apache.doris.thrift.TStatusCode;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

public class FrontendServiceGetSnapshotTest {
    private final Env env = Mockito.mock(Env.class);
    private final InternalCatalog catalog = Mockito.mock(InternalCatalog.class);
    private final BackupHandler backupHandler = Mockito.mock(BackupHandler.class);
    private final FrontendServiceImpl service = new FrontendServiceImpl(Mockito.mock(ExecuteEnv.class));
    private MockedStatic<Env> envMock;

    @BeforeEach
    public void setUp() {
        envMock = Mockito.mockStatic(Env.class);
        envMock.when(Env::getCurrentEnv).thenReturn(env);
        envMock.when(Env::getCurrentInternalCatalog).thenReturn(catalog);
        Mockito.when(env.isMaster()).thenReturn(true);
        Mockito.when(env.getBackupHandler()).thenReturn(backupHandler);
    }

    @AfterEach
    public void tearDown() {
        envMock.close();
    }

    @Test
    public void testGetSnapshotLooksUpRequestDatabase() throws Exception {
        Database db1 = Mockito.mock(Database.class);
        Database db2 = Mockito.mock(Database.class);
        Mockito.when(db1.getId()).thenReturn(101L);
        Mockito.when(db2.getId()).thenReturn(202L);
        Mockito.when(catalog.getDbNullable("db1")).thenReturn(db1);
        Mockito.when(catalog.getDbNullable("db2")).thenReturn(db2);

        Snapshot snapshot1 = Mockito.mock(Snapshot.class);
        Mockito.when(snapshot1.getMetaSize()).thenReturn(10L);
        Mockito.when(snapshot1.getJobInfoSize()).thenReturn(20L);
        Mockito.when(snapshot1.getMeta()).thenReturn(new byte[] {1});
        Mockito.when(snapshot1.getJobInfo()).thenReturn(new byte[] {2});
        Mockito.when(snapshot1.getExpiredAt()).thenReturn(1000L);
        Mockito.when(snapshot1.getCommitSeq()).thenReturn(7L);

        Snapshot snapshot2 = Mockito.mock(Snapshot.class);
        Mockito.when(snapshot2.getMetaSize()).thenReturn(30L);
        Mockito.when(snapshot2.getJobInfoSize()).thenReturn(40L);
        Mockito.when(snapshot2.getMeta()).thenReturn(new byte[] {3});
        Mockito.when(snapshot2.getJobInfo()).thenReturn(new byte[] {4});
        Mockito.when(snapshot2.getExpiredAt()).thenReturn(2000L);
        Mockito.when(snapshot2.getCommitSeq()).thenReturn(9L);

        Mockito.when(backupHandler.getSnapshot(101L, "same_label")).thenReturn(snapshot1);
        Mockito.when(backupHandler.getSnapshot(202L, "same_label")).thenReturn(snapshot2);

        TGetSnapshotResult result1 = service.getSnapshot(request("db1", "same_label"));
        Assertions.assertEquals(TStatusCode.OK, result1.getStatus().getStatusCode());
        Assertions.assertArrayEquals(new byte[] {1}, result1.getMeta());
        Assertions.assertArrayEquals(new byte[] {2}, result1.getJobInfo());
        Assertions.assertEquals(7L, result1.getCommitSeq());

        TGetSnapshotResult result2 = service.getSnapshot(request("db2", "same_label"));
        Assertions.assertEquals(TStatusCode.OK, result2.getStatus().getStatusCode());
        Assertions.assertArrayEquals(new byte[] {3}, result2.getMeta());
        Assertions.assertArrayEquals(new byte[] {4}, result2.getJobInfo());
        Assertions.assertEquals(9L, result2.getCommitSeq());
    }

    @Test
    public void testGetSnapshotUnknownDatabase() throws Exception {
        Mockito.when(catalog.getDbNullable("missing")).thenReturn(null);

        TGetSnapshotResult result = service.getSnapshot(request("missing", "same_label"));

        Assertions.assertEquals(TStatusCode.SNAPSHOT_NOT_EXIST, result.getStatus().getStatusCode());
        Mockito.verify(backupHandler, Mockito.never()).getSnapshot(Mockito.anyLong(), Mockito.anyString());
    }

    private TGetSnapshotRequest request(String db, String label) {
        TGetSnapshotRequest request = new TGetSnapshotRequest();
        request.setUser("root");
        request.setPasswd("");
        request.setDb(db);
        request.setLabelName(label);
        request.setSnapshotName(label);
        request.setSnapshotType(TSnapshotType.LOCAL);
        request.setToken("test-token");
        return request;
    }
}
