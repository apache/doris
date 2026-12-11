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

suite("test_javaudaf_initialization_failure") {
    def jarPath = "${context.file.parent}/jars/java-udf-case-jar-with-dependencies.jar"
    scp_udf_file_to_all_be(jarPath)
    scp_udf_file_to_all_fe(jarPath)

    sql "DROP FUNCTION IF EXISTS udaf_initialization_failure(int)"
    sql """CREATE AGGREGATE FUNCTION udaf_initialization_failure(int) RETURNS BIGINT PROPERTIES (
        "file"="file://${jarPath}",
        "symbol"="org.apache.doris.udf.InitFailureUdaf",
        "always_nullable"="false",
        "type"="JAVA_UDF"
    )"""

    // A constructor rejection must reach SQL as its original error, without terminating BE.
    for (int attempt = 0; attempt < 2; attempt++) {
        test {
            sql """SELECT udaf_initialization_failure(CAST(number AS INT))
                   FROM numbers("number"="1")"""
            exception "UDAF initialization rejected for regression test"
        }
    }
}
