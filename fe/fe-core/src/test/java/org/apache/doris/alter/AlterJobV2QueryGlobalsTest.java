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

package org.apache.doris.alter;

import org.apache.doris.catalog.KeysType;
import org.apache.doris.persist.gson.GsonUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.util.Collections;

/**
 * An alter job's tasks carry TQueryGlobals, whose now_string a backend requires when it decodes the
 * task. A job created by a frontend daemon (InternalSchemaInitializer upgrading the audit table)
 * has no ConnectContext; it used to send an empty TQueryGlobals, and the backend cancelled the job.
 */
public class AlterJobV2QueryGlobalsTest {

    @Test
    public void testJobWithoutSessionCarriesCompleteQueryGlobals() {
        ConnectContext.remove();
        Assertions.assertNull(ConnectContext.get());

        SchemaChangeJobV2 job = new SchemaChangeJobV2("", 1L, 2L, 3L, "audit_log", 1000L);

        Assertions.assertTrue(job.queryGlobals.isSetNowString());
        Assertions.assertTrue(job.queryGlobals.isSetTimestampMs());
        Assertions.assertTrue(job.queryGlobals.isSetTimeZone());
        Assertions.assertNotNull(job.queryOptions);
    }

    @Test
    public void testQueryGlobalsSurviveJobReplay() throws Exception {
        ConnectContext.remove();
        assertReplay(new CloudSchemaChangeJobV2("", 1L, 2L, 3L, "date", 1000L));
        assertReplay(new RollupJobV2("", 1L, 2L, 3L, "date", 1000L, 4L, 5L, "date", "r",
                Collections.emptyList(), null, 6, 7, KeysType.DUP_KEYS, (short) 1, null, Collections.emptyMap()));
    }

    private void assertReplay(AlterJobV2 job) throws Exception {
        job.queryGlobals.setNowString("2025-01-01 09:00:00").setTimestampMs(1735689600123L)
                .setNanoSeconds(123456789).setTimeZone("Asia/Tokyo").setLcTimeNames("ja_JP");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        job.write(new DataOutputStream(bytes));
        AlterJobV2 replayed = AlterJobV2.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
        Assertions.assertEquals(job.queryGlobals, replayed.queryGlobals);
        replayed.queryGlobals.validate();
    }

    @Test
    public void testReplayLegacyQueryGlobals() throws Exception {
        ConnectContext.remove();
        AlterJobV2 job = new SchemaChangeJobV2("", 1L, 2L, 3L, "date", 1000L);
        JsonObject json = GsonUtils.GSON.toJsonTree(job, AlterJobV2.class).getAsJsonObject();
        // Previous versions persisted an empty object or did not write queryGlobals.
        json.add("queryGlobals", new JsonObject());
        assertLegacyReplay(json, job.createTimeMs);
        json.remove("queryGlobals");
        assertLegacyReplay(json, job.createTimeMs);
    }

    private void assertLegacyReplay(JsonObject json, long createTimeMs) throws Exception {
        AlterJobV2 replayed = GsonUtils.GSON.fromJson(json.deepCopy(), AlterJobV2.class);
        replayed.queryGlobals.validate();
        Assertions.assertEquals(createTimeMs, replayed.queryGlobals.getTimestampMs());
        Assertions.assertTrue(replayed.queryGlobals.isSetTimeZone());
    }
}
