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

import org.apache.doris.regression.util.Http

suite("test_checkpoint_keeps_global_variables", "nonConcurrent") {
    // Only the master makes checkpoints, and each FE shows its own copy of these variables.
    String masterIp = getMasterIp()
    String masterUrl = "jdbc:mysql://${masterIp}:${getMasterPort('mysql')}/"
    String haInfoUrl = "http://${masterIp}:${getMasterPort()}/api/show_meta_info?action=SHOW_HA"
    def journalId = { String name ->
        def response = Http.opsGet(haInfoUrl, true, false, context.config.feHttpUser, context.config.feHttpPassword)
        assertEquals(0, response.code)
        return response.data[name] as long
    }

    connect(context.config.jdbcUser, context.config.jdbcPassword, masterUrl) {
        setFeConfigTemporary([force_do_metadata_checkpoint: true]) {
            setGlobalVarTemporary([audit_plugin_max_sql_length: 1000]) {
                long olderValue = journalId("current_journal_id")
                // Close the part of the edit log that has this value, so that the next checkpoint replays it. The FE
                // closes it after it has answered the client, so only the second entry makes sure that this is done.
                setFeConfigTemporary([edit_log_roll_num: 1]) {
                    2.times { sql "SET GLOBAL audit_plugin_max_sql_length = 1000" }
                }

                sql "SET GLOBAL audit_plugin_max_sql_length = 2000"
                // There is at most one checkpoint a minute.
                awaitUntil(300, 5) { journalId("last_checkpoint_version") >= olderValue }
                qt_after_checkpoint "SELECT @@global.audit_plugin_max_sql_length"
            }
        }
    }
}
