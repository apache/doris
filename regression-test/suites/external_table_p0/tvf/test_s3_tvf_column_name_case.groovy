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

suite("test_s3_tvf_column_name_case", "p0,external") {
    // The fixtures (lance_build_column_case.py) are preinstalled in the MinIO container of the Iceberg
    // external environment, so this suite shares its switch.
    String enabled = context.config.otherConfigs.get("enableIcebergTest")
    if (enabled == null || !enabled.equalsIgnoreCase("true")) {
        logger.info("disable S3 TVF column name case test because the Iceberg MinIO environment is disabled.")
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String storage = """
            "s3.endpoint" = "http://${externalEnvIp}:${minioPort}",
            "s3.access_key" = "admin",
            "s3.secret_key" = "password",
            "s3.region" = "us-east-1",
            "use_path_style" = "true"
    """
    String lance = """s3("uri" = "s3://warehouse/lance/column_case_sigma.lance", ${storage}, "format" = "lance")"""
    String parquet = """s3("uri" = "s3://warehouse/lance/column_case_sigma.parquet", ${storage},
            "format" = "parquet")"""

    // Σ and ς are equal ignoring case, but their lower cases differ (σ and ς): Doris tells them apart as Spark
    // does, so both columns stay and each name picks out its own column; σ, the lower case of Σ, names Σ.
    order_qt_lance_desc """DESC FUNCTION ${lance}"""
    order_qt_lance_all """SELECT * FROM ${lance}"""
    order_qt_lance_by_name """SELECT row_id, `Σ`, `σ`, `ς` FROM ${lance}"""
    order_qt_lance_filter """SELECT row_id, `Σ` FROM ${lance} WHERE `ς` > 100"""

    // A Parquet file's column names fold only their ASCII letters: UserName shows as username, while Σ keeps
    // its spelling, the one BE finds in the file (as σ, every row read NULL).
    order_qt_parquet_desc """DESC FUNCTION ${parquet}"""
    order_qt_parquet_all """SELECT * FROM ${parquet}"""
    order_qt_parquet_by_name """SELECT row_id, USERNAME, `Σ`, `σ`, `ς` FROM ${parquet}"""
    order_qt_parquet_filter """SELECT row_id, `Σ` FROM ${parquet} WHERE `ς` > 100"""
}
