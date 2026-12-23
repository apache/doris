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

import org.apache.doris.nereids.sqltest.SqlTestBase;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Tests for SHOW CREATE MATERIALIZED VIEW DDL output.
 */
public class ShowCreateMTMVTest extends SqlTestBase {

    @Override
    protected void runBeforeAll() throws Exception {
        super.runBeforeAll();
        createTable("CREATE TABLE IF NOT EXISTS show_create_mtmv_base (\n"
                + "    id bigint,\n"
                + "    score bigint\n"
                + ")\n"
                + "DUPLICATE KEY(id)\n"
                + "DISTRIBUTED BY HASH(id) BUCKETS 1\n"
                + "PROPERTIES (\n"
                + "  \"replication_num\" = \"1\"\n"
                + ")\n");
    }

    // SHOW CREATE quotes the MV name, so the DDL re-executes for a reserved word or a name with '-'
    @Test
    public void testShowCreateQuotesMVName() throws Exception {
        Database db = Env.getCurrentEnv().getInternalCatalog().getDbOrAnalysisException("test");
        for (String name : new String[] {"select", "mv-show-quoted-name"}) {
            createMvByNereids("create materialized view `" + name + "` "
                    + "BUILD DEFERRED REFRESH COMPLETE ON MANUAL\n"
                    + "DISTRIBUTED BY RANDOM BUCKETS 1\n"
                    + "PROPERTIES ('replication_num' = '1')\n"
                    + "as select * from test.show_create_mtmv_base;");

            MTMV mtmv = (MTMV) db.getTableOrAnalysisException(name);
            String ddl = Env.getMTMVDdl(mtmv);

            Assertions.assertTrue(ddl.startsWith("CREATE MATERIALIZED VIEW `" + name + "`\n"),
                    "SHOW CREATE should quote the MV name, but got:\n" + ddl);
            createMvByNereids(ddl.replace("`" + name + "`", "`" + name + "_copy`"));
            Assertions.assertNotNull(db.getTableNullable(name + "_copy"),
                    "The DDL from SHOW CREATE should re-create the MV:\n" + ddl);
        }
    }
}
