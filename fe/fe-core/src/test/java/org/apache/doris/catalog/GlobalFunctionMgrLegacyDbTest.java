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

import org.apache.doris.common.AnalysisException;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;

public class GlobalFunctionMgrLegacyDbTest {

    @Test
    public void testReplayAddFunctionClearsLegacyDatabase() throws Exception {
        GlobalFunctionMgr mgr = new GlobalFunctionMgr();
        ScalarFunction legacy = createUdf("legacy_db", "legacy_global_udf");
        ScalarFunction alreadyNull = createUdf(null, "normal_global_udf");

        mgr.replayAddFunction(legacy);
        mgr.replayAddFunction(alreadyNull);

        Assertions.assertNull(legacy.getFunctionName().getDb());
        Assertions.assertNull(alreadyNull.getFunctionName().getDb());
        Assertions.assertNotNull(mgr.getFunction(search("legacy_global_udf")));
        Assertions.assertNotNull(mgr.getFunction(search("normal_global_udf")));
        assertUnknown(mgr, qualifiedSearch("legacy_db", "legacy_global_udf"));
        assertUnknown(mgr, qualifiedSearch("other_db", "legacy_global_udf"));
    }

    @Test
    public void testImageReloadClearsLegacyDatabase() throws Exception {
        GlobalFunctionMgr mgr = new GlobalFunctionMgr();
        ScalarFunction legacy = createUdf("legacy_db", "legacy_global_udf");
        ScalarFunction alreadyNull = createUdf(null, "normal_global_udf");
        mgr.replayAddFunction(legacy);
        mgr.replayAddFunction(alreadyNull);
        // Replay clears db; restore it on the in-memory object to serialize a legacy image.
        legacy.getFunctionName().setDb("legacy_db");

        ByteArrayOutputStream outputStream = new ByteArrayOutputStream();
        mgr.write(new DataOutputStream(outputStream));
        GlobalFunctionMgr loaded = GlobalFunctionMgr.read(
                new DataInputStream(new ByteArrayInputStream(outputStream.toByteArray())));

        Function loadedLegacy = loaded.getFunction(search("legacy_global_udf"));
        Function loadedNormal = loaded.getFunction(search("normal_global_udf"));
        Assertions.assertNull(loadedLegacy.getFunctionName().getDb());
        Assertions.assertNull(loadedNormal.getFunctionName().getDb());
        Assertions.assertEquals("legacy_db", legacy.getFunctionName().getDb());
        assertUnknown(loaded, qualifiedSearch("legacy_db", "legacy_global_udf"));
    }

    @Test
    public void testReplayDropFunctionClearsLegacyDatabase() throws Exception {
        GlobalFunctionMgr mgr = new GlobalFunctionMgr();
        ScalarFunction legacy = createUdf("legacy_db", "legacy_global_udf");
        mgr.replayAddFunction(legacy);
        Assertions.assertNotNull(mgr.getFunction(search("legacy_global_udf")));

        // Legacy 2.1/3.0/3.1 journals also recorded the session db on OP_DROP_GLOBAL_FUNCTION.
        FunctionSearchDesc legacyDropDesc = qualifiedSearch("legacy_db", "legacy_global_udf");
        mgr.replayDropFunction(legacyDropDesc);

        Assertions.assertNull(legacyDropDesc.getName().getDb());
        Assertions.assertTrue(mgr.getFunctions().isEmpty());
        assertUnknown(mgr, search("legacy_global_udf"));
    }

    private static void assertUnknown(GlobalFunctionMgr mgr, FunctionSearchDesc desc) {
        AnalysisException ex = Assertions.assertThrows(AnalysisException.class, () -> mgr.getFunction(desc));
        Assertions.assertTrue(ex.getMessage().contains("Unknown function"), ex.getMessage());
    }

    private static FunctionSearchDesc search(String name) {
        return new FunctionSearchDesc(new FunctionName(name), new Type[] {Type.STRING}, false);
    }

    private static FunctionSearchDesc qualifiedSearch(String db, String name) {
        return new FunctionSearchDesc(new FunctionName(db, name), new Type[] {Type.STRING}, false);
    }

    private static ScalarFunction createUdf(String db, String name) {
        return ScalarFunction.createUdf(
                Function.BinaryType.JAVA_UDF,
                new FunctionName(db, name),
                new Type[] {Type.STRING},
                Type.STRING,
                false,
                null,
                "com.example.LegacyGlobalUdf",
                null,
                null);
    }
}
