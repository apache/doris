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

import org.apache.doris.regression.suite.ClusterOptions

// A BUILD INDEX job that is unfinished when a checkpoint writes the FE image must survive an FE restart
// from that image, and then build the index for the rows loaded before the index was added.
suite("test_build_index_job_checkpoint_restart_fe", "docker") {
    if (isCloudMode()) {
        return
    }
    def options = new ClusterOptions()
    options.setFeNum(1)
    options.setBeNum(1)
    options.cloudMode = false
    // Roll the edit log on every write, so that the next checkpoint covers the newest journal entries.
    options.feConfigs += ['edit_log_roll_num=1']

    docker(options) {
        def showHa = {
            def masterFe = cluster.getMasterFe()
            def conn = new URL("http://${masterFe.host}:${masterFe.httpPort}/api/show_meta_info?action=SHOW_HA")
                    .openConnection()
            def encoding = Base64.getEncoder().encodeToString((context.config.feHttpUser + ":" +
                    (context.config.feHttpPassword == null ? "" : context.config.feHttpPassword)).getBytes("UTF-8"))
            conn.setRequestProperty("Authorization", "Basic ${encoding}")
            def response = parseJson(conn.getInputStream().getText())
            assertEquals(0, response.code)
            return response.data
        }
        def showBuildIndex = {
            return sql_return_maparray("""SHOW BUILD INDEX WHERE TableName = "test_build_index_job_ckpt" """)
        }

        sql "DROP TABLE IF EXISTS test_build_index_job_ckpt"
        sql """
            CREATE TABLE test_build_index_job_ckpt (k1 INT, v1 VARCHAR(64))
            DUPLICATE KEY(k1) DISTRIBUTED BY HASH(k1) BUCKETS 1
            PROPERTIES ("replication_num" = "1", "disable_auto_compaction" = "true")
        """
        sql "INSERT INTO test_build_index_job_ckpt VALUES (1, 'alpha beta'), (2, 'gamma delta')"
        sql "ALTER TABLE test_build_index_job_ckpt ADD INDEX idx_v1 (v1) USING INVERTED PROPERTIES ('parser' = 'english')"

        // A precommitted two-phase-commit load keeps BUILD INDEX waiting for it.
        def txnId = -1L
        streamLoad {
            table "test_build_index_job_ckpt"
            set 'column_separator', ','
            set 'two_phase_commit', 'true'
            inputText "3,epsilon zeta\n"
            check { result, exception, startTime, endTime ->
                if (exception != null) {
                    throw exception
                }
                def json = parseJson(result)
                assertEquals("success", json.Status.toLowerCase())
                txnId = json.TxnId as long
            }
        }

        sql "BUILD INDEX idx_v1 ON test_build_index_job_ckpt"
        def jobs = showBuildIndex()
        assertEquals(1, jobs.size())
        def jobId = jobs[0].JobId
        assertEquals("WAITING_TXN", jobs[0].State)

        // Wait for an image that contains the job, so that the restart does not replay the job's journal entry.
        long journalId = showHa().current_journal_id as long
        awaitUntil(300, 2) {
            (showHa().last_checkpoint_version as long) >= journalId
        }

        cluster.restartFrontends()
        sleep(30000)
        context.reconnectFe()

        // The restarted FE must load an image that holds the job, not one older than the job's journal entry.
        def startupImageLoads = new File(cluster.getMasterFe().getLogFilePath()).readLines()
                .findAll { it.contains("start load image from") && it.contains("is ckpt: false") }
        long startupImage = (startupImageLoads.last() =~ /image\.(\d+)/)[0][1] as long
        assertTrue(startupImage >= journalId,
                "the restarted FE loaded image.${startupImage}, which misses journal id ${journalId}")

        jobs = showBuildIndex()
        assertEquals(1, jobs.size())
        assertEquals(jobId, jobs[0].JobId)
        assertEquals("WAITING_TXN", jobs[0].State)

        // Once the load is aborted, the job builds the index for the rows loaded before the index was added.
        streamLoad {
            table "test_build_index_job_ckpt"
            set 'txn_id', txnId.toString()
            set 'txn_operation', 'abort'
            inputText ""
            twoPhaseCommit true
            check { result, exception, startTime, endTime ->
                if (exception != null) {
                    throw exception
                }
                assertEquals("success", parseJson(result).status.toLowerCase())
            }
        }
        awaitUntil(300, 2) {
            def state = showBuildIndex()[0].State
            assertNotEquals("CANCELLED", state)
            state == "FINISHED"
        }

        sql "SET enable_match_without_inverted_index = false"
        order_qt_match_old_rows """SELECT k1, v1 FROM test_build_index_job_ckpt WHERE v1 MATCH_ANY 'alpha' ORDER BY k1"""
    }
}
