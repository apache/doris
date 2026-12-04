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

// Parquet and ORC both store DATE as days since 1970-01-01 in the proleptic Gregorian calendar,
// which differs from Doris's MySQL-calendar day number for 0000-01-01 .. 0000-02-28. The writer
// (which shares the Arrow date32 encoder) and the reader must therefore agree, otherwise a table
// exported and re-read by Doris comes back shifted by a day.
// See https://github.com/apache/doris/issues/67366
suite("test_outfile_date_year_zero", "p0") {
    String ak = getS3AK()
    String sk = getS3SK()
    String s3_endpoint = getS3Endpoint()
    String region = getS3Region()
    String bucket = context.config.otherConfigs.get("s3BucketName")
    String pathStyle = getS3Provider().equalsIgnoreCase("OSS") ? "false" : "true"

    def outFilePath = "${bucket}/outfile/date_year_zero/exp_"

    sql """ DROP TABLE IF EXISTS test_outfile_date_year_zero_table """
    sql """
        CREATE TABLE test_outfile_date_year_zero_table (
            `id` INT NOT NULL,
            `d` DATE NULL
        ) ENGINE=OLAP
        DUPLICATE KEY(`id`)
        DISTRIBUTED BY HASH(`id`) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
    """
    // 0000-01-01 .. 0000-02-28 are the window where the two calendars disagree; 0000-03-01 onwards
    // they coincide, so keep dates on both sides of the boundary plus the two range limits.
    sql """
        INSERT INTO test_outfile_date_year_zero_table VALUES
            (1, '0000-01-01'), (2, '0000-01-31'), (3, '0000-02-28'), (4, '0000-03-01'),
            (5, '0001-01-01'), (6, '1969-12-31'), (7, '1970-01-01'), (8, '2024-01-01'),
            (9, '9999-12-31'), (10, NULL);
    """

    // Cast to string: the MySQL JDBC driver cannot materialise a year-zero DATE as java.sql.Date.
    order_qt_source """
        SELECT CAST(id AS STRING), CAST(d AS STRING) FROM test_outfile_date_year_zero_table
    """

    String parquetUri
    def outfile_to_S3 = { format, whereClause = "" ->
        def res = sql """
            SELECT * FROM test_outfile_date_year_zero_table t ${whereClause}
            INTO OUTFILE "s3://${outFilePath}"
            FORMAT AS ${format}
            PROPERTIES (
                "s3.endpoint" = "${s3_endpoint}",
                "s3.region" = "${region}",
                "s3.secret_key"="${sk}",
                "s3.access_key" = "${ak}",
                "use_path_style" = "${pathStyle}"
            );
        """
        def outfile_url = res[0][3]
        // Keep the returned object URI independent of virtual-hosted versus path-style endpoints.
        def uri = outfile_url.substring(0, outfile_url.length() - 1) + "0." + format
        if (format == "parquet") {
            parquetUri = uri
        }
        return """
            SELECT CAST(id AS STRING), CAST(d AS STRING) FROM S3 (
                "uri" = "${uri}",
                "ACCESS_KEY" = "${ak}",
                "SECRET_KEY" = "${sk}",
                "format" = "${format}",
                "region" = "${region}",
                "s3.endpoint" = "${s3_endpoint}",
                "use_path_style" = "${pathStyle}"
            )
        """
    }

    // Both read-backs must return exactly the source rows: same values, same NULL.
    order_qt_readback_parquet(outfile_to_S3("parquet"))
    order_qt_readback_orc(outfile_to_S3("orc"))

    // The public metadata TVF must use the same Gregorian mapping as the data reader.
    outfile_to_S3("parquet", "WHERE id = 3")
    order_qt_parquet_date_metadata """
        SELECT stats_min_value, stats_max_value FROM parquet_meta(
            "uri" = "${parquetUri}", "s3.access_key" = "${ak}", "s3.secret_key" = "${sk}",
            "endpoint" = "${s3_endpoint}", "region" = "${region}",
            "use_path_style" = "${pathStyle}", "mode" = "parquet_metadata")
        WHERE path_in_schema = 'd'
        ORDER BY row_group_id
    """
}
