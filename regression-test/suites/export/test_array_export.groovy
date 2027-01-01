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

import org.apache.doris.regression.util.ExportTestHelper
import org.apache.doris.regression.util.Hdfs

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Paths

// An explicit priority prevents the framework from adding p0 to this HDFS-dependent suite.
suite("test_array_export", "p2,export,external") {
    // HDFS downloads reuse this directory when HDFS is enabled.
    def localDataDir = new File(new File(System.getProperty("java.io.tmpdir")), "doris-case"+UUID.randomUUID().toString().replaceAll("-", ""))

    def download_from_hdfs= {String label_path ->
        String hdfsFs1 = context.config.otherConfigs.get("hdfsFs")
        String hdfsUser1 = context.config.otherConfigs.get("hdfsUser")
        Hdfs hdfs = new Hdfs(hdfsFs1, hdfsUser1, localDataDir.getAbsolutePath())
        return hdfs.downLoad(label_path)
    }

    // define the table and out file path
    def tableName = "array_outfile_test"
    def storage = new ExportTestHelper(delegate)
    String prefix = "regression/test_array_export/${UUID.randomUUID()}/"

    def create_test_table = {testTablex ->
        sql """ DROP TABLE IF EXISTS ${tableName} """

        def result1 = sql """
            CREATE TABLE IF NOT EXISTS ${tableName} (
              `k1` INT(11) NULL COMMENT "",
              `k2` ARRAY<SMALLINT> NOT NULL COMMENT "",
              `k3` ARRAY<INT(11)> NOT NULL COMMENT "",
              `k4` ARRAY<BIGINT> NOT NULL COMMENT "",
              `k5` ARRAY<CHAR> NOT NULL COMMENT "",
              `k6` ARRAY<VARCHAR(20)> NULL COMMENT "",
              `k7` ARRAY<DATE> NOT NULL COMMENT "",
              `k8` ARRAY<DATETIME> NOT NULL COMMENT "",
              `k9` ARRAY<FLOAT> NOT NULL COMMENT "",
              `k10` ARRAY<DOUBLE> NOT NULL COMMENT "",
              `k11` ARRAY<DECIMALV3(27, 9)> NULL COMMENT ""
            ) ENGINE=OLAP
            DUPLICATE KEY(`k1`)
            DISTRIBUTED BY HASH(`k1`) BUCKETS 1
            PROPERTIES (
            "replication_allocation" = "tag.location.default: 1",
            "storage_format" = "V2"
            )
        """

        // DDL/DML return 1 row and 3 column, the only value is update row count
        assertTrue(result1.size() == 1)
        assertTrue(result1[0].size() == 1)
        assertTrue(result1[0][0] == 0, "Create table should update 0 rows")
        sql """ INSERT INTO ${tableName} VALUES
                        (1, [1, 2, 3], [32767, 32768, 32769], [65534, 65535, 65536], ['a', 'b', 'c'], ["hello", "world"],
                        ['2022-07-13'], ['2022-08-15 12:30:00'], [0.331111, 0.672222], [3.141592, 0.878787], [4.2222, 5.5555, 6.67])
                        """

        sql """ INSERT INTO ${tableName} VALUES
                        (2, [4, 5, 6], [32767, 32768, 32769], [65534, 65535, 65536], ['d', 'e', 'f'], ["good", "luck"],
                        ['2022-07-13'], ['2022-08-15 15:59:59'], [0.333336, 0.666677], [3.141592, 0.878787], [4.22222, 5.5555555, 6.6666777])
                        """
    }

    def export_to_hdfs = {exportTable, exportLable, hdfsPath, exportFormat, BrokerName, HdfsUserName, HdfsPasswd->
        sql """ EXPORT TABLE ${exportTable}
                TO "${hdfsPath}"
                PROPERTIES (
                    "label" = "${exportLable}",
                    "column_separator"=",",
                    "format"="${exportFormat}"
                )
                WITH HDFS (
                    "username"="${HdfsUserName}",
                    "password"="${HdfsPasswd}",
                    "fs.defaultFS"="${context.config.otherConfigs.get('hdfsFs')}"
                )
            """
    }

    def select_out_file = {exportTable, HdfsPath, outFormat, BrokerName, HdfsUserName, HdfsPasswd->

        def sqlString = """
            SELECT * FROM ${exportTable}
            INTO OUTFILE "${HdfsPath}"
            FORMAT AS ${outFormat}
            PROPERTIES
            (
                "fs.defaultFS"="${context.config.otherConfigs.get('hdfsFs')}",
                "line_delimiter" = "\n",
                "max_file_size" = "10MB",
                "broker.username"="${HdfsUserName}",
                "broker.password"="${HdfsPasswd}"
            )
        """
        logger.info("sqlString: ${sqlString}")
        sql sqlString
    }

    def check_export_result = {checklabel->
        def max_try_milli_secs = 15000
        while(max_try_milli_secs) {
            def result = sql "show export where label='${checklabel}'"
            if(result[0][2] == "FINISHED") {
                break
            } else {
                sleep(1000)  // wait 1 second every time
                max_try_milli_secs -= 1000
                if(max_try_milli_secs <= 0) {
                    assertEquals(1,2)
                }
            }
        }
    }

    def check_download_result={resultlist, expectedTotalRows->
        int totalLines = 0
        for(String oneFile :resultlist) {
            totalLines += getTotalLine(oneFile)
            deleteFile(oneFile)
        }
        assertEquals(expectedTotalRows, totalLines)
    }

    // case1: test "select ...into outfile ...."
    File csvDownloadDir = Files.createTempDirectory("test_array_export-").toFile()
    try {
        create_test_table.call(tableName)

        qt_select_default """ SELECT * FROM ${tableName} t ORDER BY k1; """

        // check outfile
        sql """SELECT * FROM ${tableName} ORDER BY k1
               INTO OUTFILE "${storage.uri(prefix)}" FORMAT AS CSV
               PROPERTIES (${storage.storageProperties()})"""
        List<File> files = storage.downloadFiles(prefix, csvDownloadDir)
        assertEquals(1, files.size())
        List<String> outLines = Files.readAllLines(Paths.get(files[0].getAbsolutePath()), StandardCharsets.UTF_8);
        List<String> baseLines = Files.readAllLines(Paths.get("""${context.config.dataPath}/export/test_array_export.out"""), StandardCharsets.UTF_8)
        assertEquals(2, outLines.size())
        for (int j = 0; j < outLines.size(); j ++) {
            String[] outLine = outLines.get(j).split("\t")
            String[] baseLine = baseLines.get(j + 2).split("\t")
            assert outLine.length == baseLine.length
        }
    } finally {
        csvDownloadDir.deleteDir()
        try_sql("DROP TABLE IF EXISTS ${tableName}")
        storage.deleteFiles(prefix)
    }
    
    
    if (enableHdfs()) {
        if (!localDataDir.mkdir()) {
            throw new IOException("create dir failed: ${localDataDir}")
        }
        def brokerName = getBrokerName()
        def hdfsUser = getHdfsUser()
        def hdfsPasswd = getHdfsPasswd()
        def hdfsDataDir = getHdfsDataDir()

        // case2: test "select ...into outfile 'hdfs_path'"
        try {
            create_test_table.call(tableName)

            def resultCount = sql "select count(*) from ${tableName}"
            def currentTotalRows = resultCount[0][0]

            def label = UUID.randomUUID().toString().replaceAll("-", "")
            def result = select_out_file(tableName, hdfsDataDir + "/" + label + "_d_", "csv", brokerName, hdfsUser, hdfsPasswd)
            result = download_from_hdfs(label + "_d_")
            check_download_result(result, currentTotalRows)
        } finally {
            try_sql("DROP TABLE IF EXISTS ${tableName}")
        }

        // case3: test "export table to hdfs"
        try {
            create_test_table.call(tableName)

            def resultCount = sql "select count(*) from ${tableName}"
            def currentTotalRows = resultCount[0][0]

            def label = UUID.randomUUID().toString().replaceAll("-", "")
            export_to_hdfs.call(tableName, label, hdfsDataDir + "/" + label+"_d_", '', brokerName, hdfsUser, hdfsPasswd)
            check_export_result(label)
            def result = download_from_hdfs(label + "_d_")
            check_download_result(result, currentTotalRows)
        } finally {
            try_sql("DROP TABLE IF EXISTS ${tableName}")
        }
        localDataDir.deleteDir()
    }
}
