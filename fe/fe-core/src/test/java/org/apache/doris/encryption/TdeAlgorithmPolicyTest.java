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

package org.apache.doris.encryption;

import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.ExceptionChecker;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.thrift.TEncryptionAlgorithm;

import com.google.common.collect.Maps;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

/**
 * Tests the resolution of the tde algorithm of a new table from the FE config and the table property.
 */
public class TdeAlgorithmPolicyTest {

    private String savedGlobalAlgorithm;

    @BeforeEach
    public void setUp() {
        savedGlobalAlgorithm = Config.doris_tde_algorithm;
    }

    @AfterEach
    public void tearDown() {
        Config.doris_tde_algorithm = savedGlobalAlgorithm;
    }

    @Test
    public void testGlobalPlaintextLetsEachTableChoose() throws Exception {
        Config.doris_tde_algorithm = "PLAINTEXT";
        Assertions.assertEquals(TEncryptionAlgorithm.PLAINTEXT, TdeAlgorithmPolicy.resolveForNewTable((String) null));
        Assertions.assertEquals(TEncryptionAlgorithm.PLAINTEXT, TdeAlgorithmPolicy.resolveForNewTable("PLAINTEXT"));
        Assertions.assertEquals(TEncryptionAlgorithm.AES256, TdeAlgorithmPolicy.resolveForNewTable("AES256"));
        Assertions.assertEquals(TEncryptionAlgorithm.SM4, TdeAlgorithmPolicy.resolveForNewTable("sm4"));
        Assertions.assertEquals(TEncryptionAlgorithm.SM4, TdeAlgorithmPolicy.resolveForNewTable(" SM4 "));
    }

    @Test
    public void testGlobalEncryptedEnforcesTheAlgorithm() throws Exception {
        Config.doris_tde_algorithm = "SM4";
        Assertions.assertEquals(TEncryptionAlgorithm.SM4, TdeAlgorithmPolicy.resolveForNewTable((String) null));
        Assertions.assertEquals(TEncryptionAlgorithm.SM4, TdeAlgorithmPolicy.resolveForNewTable("SM4"));
        Assertions.assertEquals(TEncryptionAlgorithm.SM4, TdeAlgorithmPolicy.resolveForNewTable("sm4"));
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "conflicts with the FE config doris_tde_algorithm = SM4",
                () -> TdeAlgorithmPolicy.resolveForNewTable("AES256"));
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "conflicts with the FE config doris_tde_algorithm = SM4",
                () -> TdeAlgorithmPolicy.resolveForNewTable("PLAINTEXT"));

        Config.doris_tde_algorithm = "aes256";
        Assertions.assertEquals(TEncryptionAlgorithm.AES256, TdeAlgorithmPolicy.resolveForNewTable((String) null));
        Assertions.assertEquals(TEncryptionAlgorithm.AES256, TdeAlgorithmPolicy.resolveForNewTable("AES256"));
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "conflicts with the FE config doris_tde_algorithm = AES256",
                () -> TdeAlgorithmPolicy.resolveForNewTable("SM4"));
    }

    @Test
    public void testInvalidValues() throws Exception {
        Config.doris_tde_algorithm = "PLAINTEXT";
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class, "Invalid TDE algorithm: AES128",
                () -> TdeAlgorithmPolicy.resolveForNewTable("AES128"));
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class, "Invalid TDE algorithm: ",
                () -> TdeAlgorithmPolicy.resolveForNewTable(""));

        Config.doris_tde_algorithm = "AES128";
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "Invalid FE config doris_tde_algorithm: AES128",
                () -> TdeAlgorithmPolicy.resolveForNewTable((String) null));
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "Invalid FE config doris_tde_algorithm: AES128",
                () -> TdeAlgorithmPolicy.resolveForNewTable("SM4"));
    }

    @Test
    public void testPropertyIsConsumed() throws Exception {
        Config.doris_tde_algorithm = "PLAINTEXT";
        Map<String, String> properties = Maps.newHashMap();
        properties.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "AES256");
        properties.put("replication_num", "1");
        Assertions.assertEquals(TEncryptionAlgorithm.AES256, PropertyAnalyzer.analyzeTDEAlgorithm(properties));
        Assertions.assertFalse(properties.containsKey(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM));
        Assertions.assertEquals(1, properties.size());

        Map<String, String> noProperty = Maps.newHashMap();
        noProperty.put("replication_num", "1");
        Assertions.assertEquals(TEncryptionAlgorithm.PLAINTEXT, TdeAlgorithmPolicy.resolveForNewTable(noProperty));
        Assertions.assertEquals(TEncryptionAlgorithm.PLAINTEXT,
                TdeAlgorithmPolicy.resolveForNewTable((Map<String, String>) null));

        Config.doris_tde_algorithm = "SM4";
        Assertions.assertEquals(TEncryptionAlgorithm.SM4, TdeAlgorithmPolicy.resolveForNewTable(noProperty));
        Map<String, String> conflict = Maps.newHashMap();
        conflict.put(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM, "PLAINTEXT");
        ExceptionChecker.expectThrowsWithMsg(AnalysisException.class,
                "conflicts with the FE config doris_tde_algorithm = SM4",
                () -> TdeAlgorithmPolicy.resolveForNewTable(conflict));
    }
}
