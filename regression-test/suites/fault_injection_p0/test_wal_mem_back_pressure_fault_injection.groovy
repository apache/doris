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

suite("test_wal_mem_back_pressure_fault_injection","nonConcurrent") {


    def tableName = "wal_test"
    sql """ DROP TABLE IF EXISTS ${tableName} """

    sql """
        CREATE TABLE IF NOT EXISTS ${tableName} (
            `k` int ,
            `v` int ,
        ) engine=olap
        DISTRIBUTED BY HASH(`k`) 
        BUCKETS 5 
        properties("replication_num" = "1")
        """

    def setBackPressure = { boolean enabled ->
        def be = (sql_return_maparray "show backends")[0]
        def settings = [
            group_commit_queue_mem_limit: enabled ? "0" : "67108864",
            group_commit_memory_rows_for_max_filter_ratio: enabled ? "0" : "10000"
        ]
        settings.each { key, value ->
            def (code, out, err) = update_be_config(be.Host, be.HttpPort, key, value)
            assertEquals(0, code, err)
            assertEquals("OK", parseJson(out)[0].status)
        }
    }

    boolean finish = false
    setBackPressure(true)
    def thread1 = new Thread({
    sql """ set group_commit = async_mode; """
        try {
            sql """insert into ${tableName} values(1,1)"""
        } catch (Exception e) {
            logger.info(e.getMessage())
            assertTrue(e.getMessage().contains('Communications link failure'))
        } finally {
            finish  = true
        }
    })
    thread1.start()

    while(!finish){
        def processList = sql "show processlist"
        logger.info(processList.toString())
        processList.each { item ->
            logger.info(item[1].toString())
            logger.info(item[11].toString())
            if (item[11].toString() == "group commit is not supported in nereids now".toString()){
                def res = sql "kill ${item[1]}"
                logger.info(res.toString())
            }
        }
        sleep(1000)
    }
    setBackPressure(false)

    thread1.join()

    // new test
 
    sql """ DROP TABLE IF EXISTS ${tableName} """

    sql """
        CREATE TABLE IF NOT EXISTS ${tableName} (
            `k` int ,
            `v` int ,
        ) engine=olap
        DISTRIBUTED BY HASH(`k`) 
        BUCKETS 5 
        properties("replication_num" = "1")
        """

    GetDebugPoint().clearDebugPointsForAllBEs()

    def exception = false;
    sql """ set group_commit = async_mode; """
        try {
            GetDebugPoint().enableDebugPointForAllBEs("VWalWriter.write_wal.fail")
            sql """insert into ${tableName} values(1,1)"""
            assertFalse(true);
        } catch (Exception e) {
            logger.info(e.getMessage())
            assertTrue(e.getMessage().contains('Failed to write wal!'))
            exception = true;
        } finally {
            GetDebugPoint().disableDebugPointForAllBEs("VWalWriter.write_wal.fail")
            assertTrue(exception)
        }

}