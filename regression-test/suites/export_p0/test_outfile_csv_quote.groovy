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

import java.nio.file.Files
import java.util.zip.GZIPInputStream

suite("test_outfile_csv_quote", "p0") {
    def helper = new ExportTestHelper(delegate)
    def executeSensitiveSql = { String statement ->
        def jdbcStatement = context.getConnection().createStatement()
        try {
            List<List<Object>> rows = []
            if (jdbcStatement.execute(statement)) {
                jdbcStatement.resultSet.withCloseable { resultSet ->
                    int columnCount = resultSet.metaData.columnCount
                    while (resultSet.next()) {
                        List<Object> row = []
                        for (int column = 1; column <= columnCount; column++) {
                            row.add(resultSet.getObject(column))
                        }
                        rows.add(row)
                    }
                }
            }
            return rows
        } finally {
            jdbcStatement.close()
        }
    }

    String uuid = UUID.randomUUID().toString().replace("-", "")
    String rootPrefix = "regression/export_p0/test_outfile_csv_quote/${uuid}/"
    String outfilePrefix = "${rootPrefix}outfile/result_"
    String exportPrefix = "${rootPrefix}export/"
    String exportLabel = "test_outfile_csv_quote_label_${uuid}"
    String expected = "\"id\",\"text_value\",\"nullable_value\"\n" +
            "\"1\",\"comma,\"\"quote\"\"\nnext\",\"\\N\"\n"

    File downloadDir = Files.createTempDirectory("doris-csv-quote-").toFile()
    Throwable primaryFailure = null
    try {
        sql """DROP VIEW IF EXISTS test_outfile_csv_quote_view"""
        sql """DROP TABLE IF EXISTS test_outfile_csv_quote"""
        sql """
        CREATE TABLE test_outfile_csv_quote (
            id INT NOT NULL,
            text_value STRING NOT NULL,
            nullable_value STRING NULL
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES("replication_num" = "1")
        """
        sql """
        INSERT INTO test_outfile_csv_quote
        SELECT 1, concat('comma,"quote"', unhex('0a'), 'next'), CAST(NULL AS STRING)
        """
        sql """
        CREATE VIEW test_outfile_csv_quote_view AS
        SELECT id, text_value, nullable_value FROM test_outfile_csv_quote
        """

        for (String compression : ["plain", "gz"]) {
            String prefix = "${outfilePrefix}${compression}_"
            def outfileResult = executeSensitiveSql("""
                SELECT id, text_value, nullable_value
                FROM test_outfile_csv_quote
                ORDER BY id
                INTO OUTFILE "${helper.uri(prefix)}"
                FORMAT AS CSV_WITH_NAMES
                PROPERTIES (
                    "column_separator" = ",",
                    "line_delimiter" = "\\n",
                    "csv_quote" = "true",
                    "compress_type" = "${compression}",
                    ${helper.storageProperties()}
                )
            """)
            assertEquals(1, outfileResult.size())
            assertEquals("1", outfileResult[0][0].toString())
            def files = helper.downloadFiles(prefix, downloadDir)
            assertEquals(1, files.size())
            if (compression == "gz") {
                files[0].withInputStream { input ->
                    new GZIPInputStream(input).withCloseable { gzip ->
                        assertEquals(expected, gzip.getText("UTF-8"))
                    }
                }
            } else {
                assertEquals(expected, files[0].getText("UTF-8"))
            }
        }

        executeSensitiveSql("""
        EXPORT TABLE test_outfile_csv_quote_view
        TO "${helper.uri(exportPrefix)}"
        PROPERTIES (
            "label" = "${exportLabel}",
            "format" = "csv_with_names",
            "column_separator" = ",",
            "line_delimiter" = "\\n",
            "csv_quote" = "true",
            "parallelism" = "1"
        )
        WITH S3 (${helper.storageProperties()})
        """)

        def exportRow = null
        for (int attempt = 0; attempt < 120; attempt++) {
            def rows = sql """SHOW EXPORT WHERE LABEL = "${exportLabel}" ORDER BY CreateTime DESC LIMIT 1"""
            assertEquals(1, rows.size())
            String state = rows[0][2]
            if (state == "FINISHED") {
                exportRow = rows[0]
                break
            }
            if (state == "CANCELLED") {
                throw new IllegalStateException("EXPORT failed: ${rows[0][10]}")
            }
            sleep(1000)
        }
        assertTrue(exportRow != null, "EXPORT did not reach FINISHED within 120 seconds")
        assertEquals("FINISHED", exportRow[2])
        def exportFiles = parseJson(exportRow[11])
        assertEquals("1", exportFiles.fileNumber[0][0].toString())

        def exportOutputs = helper.downloadFiles(exportPrefix, downloadDir)
        assertEquals(1, exportOutputs.size())
        assertEquals(expected, exportOutputs[0].getText("UTF-8"))

        // Validation fails before any I/O, so this negative case uses inert credentials.
        test {
            sql """
            SELECT 1
            INTO OUTFILE "${helper.uri(rootPrefix + "invalid/result_")}"
            FORMAT AS CSV
            PROPERTIES (
                "column_separator" = "|\\\"",
                "csv_quote" = "true",
                "s3.endpoint" = "https://s3.invalid",
                "s3.region" = "us-east-1",
                "s3.secret_key" = "unused",
                "s3.access_key" = "unused",
                "use_path_style" = "true"
            )
            """
            exception "must not contain double quote when csv_quote is true"
        }
    } catch (Throwable failure) {
        primaryFailure = failure
        throw failure
    } finally {
        downloadDir.deleteDir()
        try {
            helper.deleteFiles(rootPrefix)
        } catch (Throwable cleanupFailure) {
            if (primaryFailure == null) {
                throw cleanupFailure
            }
            primaryFailure.addSuppressed(cleanupFailure)
        }
    }
}
