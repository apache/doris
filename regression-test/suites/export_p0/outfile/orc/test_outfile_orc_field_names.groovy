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

suite("test_outfile_orc_field_names", "p0,external") {
    def bucket = getS3BucketName()
    def prefix = "regression/orc_field_names/${UUID.randomUUID()}/"
    def client = getS3Client()
    def storage = """
        "s3.endpoint" = "${getS3Endpoint()}",
        "s3.region" = "${getS3Region()}",
        "s3.access_key" = "${getS3AK()}",
        "s3.secret_key" = "${getS3SK()}"
    """
    try {
        sql """SELECT 17 AS `unit:price`, 'blue' AS `color, code`, 23 AS `item``id`,
                      31 AS `x<y`, 37 AS `x>y`, named_struct('unit:price', 41) AS payload
               INTO OUTFILE "s3://${bucket}/${prefix}part_"
               FORMAT AS ORC PROPERTIES (${storage})"""
        def rows = sql """SELECT `unit:price`, `color, code`, `item``id`, `x<y`, `x>y`,
                                 struct_element(payload, 'unit:price')
                          FROM s3("uri" = "s3://${bucket}/${prefix}part_*.orc",
                                  "format" = "orc", ${storage})"""
        assertEquals(1, rows.size())
        assertEquals(["17", "blue", "23", "31", "37", "41"], rows[0].collect { it.toString() })

        // An explicit schema can already quote a field. Reading by name catches double quoting.
        sql """SELECT CAST(43 AS INT) AS amount
               INTO OUTFILE "s3://${bucket}/${prefix}explicit_"
               FORMAT AS ORC PROPERTIES ("schema" = "`order:total`,int", ${storage})"""
        def explicitRows = sql """SELECT `order:total`
                                  FROM s3("uri" = "s3://${bucket}/${prefix}explicit_*.orc",
                                          "format" = "orc", ${storage})"""
        assertEquals(1, explicitRows.size())
        assertEquals("43", explicitRows[0][0].toString())
    } finally {
        client.listObjects(bucket, prefix).objectSummaries.each { client.deleteObject(bucket, it.key) }
    }
}
