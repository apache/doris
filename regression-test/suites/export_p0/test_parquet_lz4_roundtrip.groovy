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

suite("test_parquet_lz4_roundtrip", "p0,external") {
    def bucket = getS3BucketName()
    def prefix = "regression/parquet_lz4/${UUID.randomUUID()}/"
    def client = getS3Client()
    def storage = """
        "s3.endpoint" = "${getS3Endpoint()}",
        "s3.region" = "${getS3Region()}",
        "s3.access_key" = "${getS3AK()}",
        "s3.secret_key" = "${getS3SK()}"
    """
    try {
        // Exercise both fixed-width and variable-length values over several batches.
        sql """SELECT number AS id, repeat('a', number % 97) AS label_text
               FROM numbers("number" = "32768")
               INTO OUTFILE "s3://${bucket}/${prefix}part_"
               FORMAT AS PARQUET PROPERTIES ("compress_type" = "LZ4", ${storage})"""
        def rows = sql """SELECT count(*), sum(id), sum(if(label_text <=> repeat('a', id % 97), 0, 1))
                          FROM s3("uri" = "s3://${bucket}/${prefix}*.parquet",
                                  "format" = "parquet", ${storage})"""
        assertEquals(["32768", "536854528", "0"], rows[0].collect { it.toString() })
    } finally {
        client.listObjects(bucket, prefix).objectSummaries.each { client.deleteObject(bucket, it.key) }
    }
}
