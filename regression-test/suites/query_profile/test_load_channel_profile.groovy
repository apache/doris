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

import org.apache.doris.regression.action.ProfileAction

suite('test_load_channel_profile') {
    sql "set enable_profile=true;"
    sql "set profile_level=3;"
    sql "set enable_memtable_on_sink_node=false;"

    sql "drop table if exists t;"
    sql """
        CREATE TABLE IF NOT EXISTS t(
            a INT,
            b INT
        ) ENGINE=OLAP
        DUPLICATE KEY(a)
        DISTRIBUTED BY RANDOM BUCKETS 10
        PROPERTIES (
            "replication_allocation" = "tag.location.default: 1"
        );
    """

    try {
        def marker = "test_load_channel_profile_${UUID.randomUUID()}"
        sql """
            /* ${marker} */ INSERT INTO t
            SELECT number, number FROM numbers("number" = "10")
        """
        qt_select """ select count(*) from t """

        // The master FE collects the INSERT profile asynchronously.
        def master = sql_return_maparray("SHOW FRONTENDS").find { it.IsMaster.toString() == "true" }
        assertNotNull(master, "Cannot locate the master FE")
        def profileAction = new ProfileAction(context,
                new InetSocketAddress(master.Host.toString(), master.HttpPort.toString().toInteger()))
        def profile = profileAction.getProfileBySql(marker)
        assertTrue(["TabletsChannel", "DeltaWriter", "MemTableWriter"].any { profile.contains(it) },
                "Missing load channel details for ${marker}")
    } finally {
        sql "set enable_profile=false;"
    }
}
