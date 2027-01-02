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

package org.apache.doris.persist;

import org.apache.doris.common.FeMetaVersion;
import org.apache.doris.meta.MetaContext;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;

public class DropAndRecoverInfoTest {
    @Test
    public void testDropInfoSerialization() throws Exception {
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();

        // 1. Write objects to file
        File file = new File("./dropInfo");
        file.createNewFile();
        DataOutputStream dos = new DataOutputStream(new FileOutputStream(file));

        DropInfo info1 = new DropInfo();
        info1.write(dos);

        DropInfo info2 = new DropInfo(1, 2, "t2", -1, "", false, true, 0);
        info2.write(dos);

        DropInfo info3 = new DropInfo(1, 3, "t3", -1, "", false, true, 0);
        info3.setTemporary(true);
        info3.write(dos);

        dos.flush();
        dos.close();

        // 2. Read objects from file
        DataInputStream dis = new DataInputStream(new FileInputStream(file));

        DropInfo rInfo1 = DropInfo.read(dis);
        Assertions.assertEquals(rInfo1, info1);

        DropInfo rInfo2 = DropInfo.read(dis);
        Assertions.assertEquals(rInfo2, info2);

        DropInfo rInfo3 = DropInfo.read(dis);
        Assertions.assertEquals(rInfo3, info3);

        Assertions.assertEquals(1, rInfo2.getDbId());
        Assertions.assertEquals(2, rInfo2.getTableId());
        Assertions.assertTrue(rInfo2.isForceDrop());
        Assertions.assertFalse(rInfo2.isTemporary());
        Assertions.assertTrue(rInfo3.isTemporary());

        Assertions.assertEquals(rInfo2, rInfo2);
        Assertions.assertNotEquals(rInfo2, this);
        Assertions.assertNotEquals(info2, new DropInfo(0, 2, "t2", -1L, "", false, true, 0));
        Assertions.assertNotEquals(info2, new DropInfo(1, 0, "t0", -1L, "", false, true, 0));
        Assertions.assertNotEquals(info2, new DropInfo(1, 2, "t2", -1L, "", false, false, 0));
        Assertions.assertEquals(info2, new DropInfo(1, 2, "t2", -1L, "", false, true, 0));
        DropInfo temporaryCopy = new DropInfo(1, 2, "t2", -1L, "", false, true, 0);
        temporaryCopy.setTemporary(true);
        Assertions.assertNotEquals(info2, temporaryCopy);

        // 3. delete files
        dis.close();
        file.delete();
    }

    @Test
    public void testRecoveryInfoSerialization() throws Exception {
        MetaContext metaContext = new MetaContext();
        metaContext.setMetaVersion(FeMetaVersion.VERSION_CURRENT);
        metaContext.setThreadLocalInfo();

        // 1. Write objects to file
        File file = new File("./recoverInfo");
        file.createNewFile();
        DataOutputStream dos = new DataOutputStream(new FileOutputStream(file));

        RecoverInfo info1 = new RecoverInfo(1, 2, 3, "a", "", "b", "", "c");
        info1.write(dos);
        dos.flush();
        dos.close();

        // 2. Read objects from file
        DataInputStream dis = new DataInputStream(new FileInputStream(file));
        RecoverInfo rInfo1 = RecoverInfo.read(dis);

        Assertions.assertEquals(1, rInfo1.getDbId());
        Assertions.assertEquals(2, rInfo1.getTableId());
        Assertions.assertEquals(3, rInfo1.getPartitionId());
        Assertions.assertEquals("a", rInfo1.getNewDbName());
        Assertions.assertEquals("b", rInfo1.getNewTableName());
        Assertions.assertEquals("c", rInfo1.getNewPartitionName());

        // 3. delete files
        dis.close();
        file.delete();
    }
}
