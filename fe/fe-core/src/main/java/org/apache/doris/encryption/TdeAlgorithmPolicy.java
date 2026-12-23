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

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.thrift.TEncryptionAlgorithm;

import java.util.List;
import java.util.Map;

/**
 * Resolves the TDE algorithm of a new table from the FE config {@code doris_tde_algorithm} and the table
 * property {@code tde_algorithm}, and checks that the keys needed by the algorithm are ready.
 *
 * <p>The FE setting defines the policy for new tables:
 * <ul>
 * <li>PLAINTEXT: new tables are plaintext by default, each table may choose AES256 or SM4 explicitly.</li>
 * <li>AES256 or SM4: every new table must use this algorithm, a table property that differs is rejected.</li>
 * </ul>
 * The resolved algorithm is persisted in the table property when the table is created and never changes
 * afterwards, so changing the FE config only affects the tables created later.
 */
public final class TdeAlgorithmPolicy {
    private TdeAlgorithmPolicy() {
    }

    private static final String SUPPORTED_VALUES = PropertyAnalyzer.PLAINTEXT + ", " + PropertyAnalyzer.AES256
            + " and " + PropertyAnalyzer.SM4;

    /**
     * Parses an algorithm name, case insensitive.
     */
    private static TEncryptionAlgorithm parseAlgorithm(String name) throws AnalysisException {
        if (name != null) {
            String value = name.trim();
            if (PropertyAnalyzer.AES256.equalsIgnoreCase(value)) {
                return TEncryptionAlgorithm.AES256;
            }
            if (PropertyAnalyzer.SM4.equalsIgnoreCase(value)) {
                return TEncryptionAlgorithm.SM4;
            }
            if (PropertyAnalyzer.PLAINTEXT.equalsIgnoreCase(value)) {
                return TEncryptionAlgorithm.PLAINTEXT;
            }
        }
        throw new AnalysisException("Invalid TDE algorithm: " + name + ". Expected " + SUPPORTED_VALUES);
    }

    /**
     * Returns the instance level algorithm configured by the FE config doris_tde_algorithm.
     */
    private static TEncryptionAlgorithm getGlobalAlgorithm() throws AnalysisException {
        try {
            return parseAlgorithm(Config.doris_tde_algorithm);
        } catch (AnalysisException e) {
            throw new AnalysisException("Invalid FE config doris_tde_algorithm: " + Config.doris_tde_algorithm
                    + ". Expected " + SUPPORTED_VALUES);
        }
    }

    /**
     * Resolves the algorithm of a new table from its properties, the tde_algorithm property is consumed.
     */
    public static TEncryptionAlgorithm resolveForNewTable(Map<String, String> properties) throws AnalysisException {
        String explicitAlgorithm = null;
        if (properties != null && properties.containsKey(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM)) {
            explicitAlgorithm = properties.remove(PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM);
            if (explicitAlgorithm == null) {
                explicitAlgorithm = "";
            }
        }
        return resolveForNewTable(explicitAlgorithm);
    }

    /**
     * Resolves the algorithm of a new table from the explicitly specified algorithm, null if not specified,
     * and the instance level policy.
     */
    static TEncryptionAlgorithm resolveForNewTable(String explicitAlgorithm) throws AnalysisException {
        TEncryptionAlgorithm globalAlgorithm = getGlobalAlgorithm();
        if (explicitAlgorithm == null) {
            return globalAlgorithm;
        }
        TEncryptionAlgorithm tableAlgorithm = parseAlgorithm(explicitAlgorithm);
        if (globalAlgorithm == TEncryptionAlgorithm.PLAINTEXT || tableAlgorithm == globalAlgorithm) {
            return tableAlgorithm;
        }
        throw new AnalysisException("The table property " + PropertyAnalyzer.PROPERTIES_TDE_ALGORITHM + " = "
                + tableAlgorithm.name() + " conflicts with the FE config doris_tde_algorithm = "
                + globalAlgorithm.name() + ", every new table must use " + globalAlgorithm.name()
                + ". Remove the table property, or set doris_tde_algorithm to PLAINTEXT to choose the algorithm"
                + " per table");
    }

    /**
     * Checks that the master key of the algorithm exists on FE and has been decrypted, otherwise BE cannot
     * generate data keys and every load into the table would fail.
     */
    public static void checkMasterKeysReady(TEncryptionAlgorithm algorithm) throws DdlException {
        if (algorithm == TEncryptionAlgorithm.PLAINTEXT) {
            return;
        }
        List<EncryptionKey> masterKeys;
        try {
            masterKeys = Env.getCurrentEnv().getKeyManager().getAllMasterKeys();
        } catch (Exception e) {
            throw new DdlException("Failed to get TDE master keys for " + algorithm.name(), e);
        }
        boolean found = false;
        if (masterKeys != null) {
            for (EncryptionKey masterKey : masterKeys) {
                if (masterKey == null || masterKey.algorithm == null
                        || masterKey.algorithm.toThrift() != algorithm) {
                    continue;
                }
                found = true;
                if (!masterKey.isDecrypted()) {
                    throw new DdlException("The TDE master key for " + algorithm.name()
                            + " has not been decrypted. Check the root key configuration.");
                }
            }
        }
        if (!found) {
            throw new DdlException("No TDE master key for " + algorithm.name()
                    + ". Check the root key configuration.");
        }
    }

    /**
     * A restored table is checked the same way as a new table: its algorithm, which comes from the backup,
     * must obey the instance level policy and the master key of the algorithm must be ready.
     */
    public static void checkRestoredTable(OlapTable table) throws AnalysisException, DdlException {
        TEncryptionAlgorithm algorithm = table.getTDEAlgorithm();
        resolveForNewTable(algorithm.name());
        checkMasterKeysReady(algorithm);
    }
}
