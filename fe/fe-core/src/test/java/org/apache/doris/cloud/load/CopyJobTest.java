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

package org.apache.doris.cloud.load;

import org.apache.doris.common.io.Text;
import org.apache.doris.load.EtlJobType;
import org.apache.doris.load.FailMsg;
import org.apache.doris.load.loadv2.LoadJob;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

class CopyJobTest {
    @Test
    void readLegacyJobAndCancelPendingWork() throws IOException {
        String json = "{\"clazz\":\"CopyJob\",\"id\":123,\"jt\":\"COPY\",\"st\":\"PENDING\",\"lb\":\"old_copy\","
                + "\"cid\":\"copy_id\",\"pty\":{\"TableName\":\"t\"}}";
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Text.writeString(new DataOutputStream(bytes), json);
        CopyJob job = (CopyJob) LoadJob.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(EtlJobType.COPY, job.getJobType());
        Assertions.assertEquals("copy_id", job.getCopyId());
        Assertions.assertEquals("t", job.getTableName());

        CopyJob pending = Mockito.spy(job);
        Mockito.doNothing().when(pending).cancelJobWithoutCheck(Mockito.any(), Mockito.eq(true), Mockito.eq(true));
        pending.analyze();
        Mockito.verify(pending).cancelJobWithoutCheck(Mockito.any(FailMsg.class), Mockito.eq(true), Mockito.eq(true));
    }
}
