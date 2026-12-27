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

// BUILD INDEX cannot write index files for data that a storage policy moved to remote storage.
// The build job must be cancelled with that reason instead of finishing with the data unindexed.
suite("test_build_index_on_cooled_data", "inverted_index") {
    if (isCloudMode()) {
        return
    }

    // A root path of its own keeps runs that share the bucket from removing each other's files.
    String rootPath = "regression/build_index_on_cooled_data/${UUID.randomUUID().hashCode().abs()}"

    sql "DROP TABLE IF EXISTS build_index_on_cooled_data FORCE"
    sql "DROP STORAGE POLICY IF EXISTS build_index_on_cooled_data_policy"
    sql "DROP RESOURCE IF EXISTS 'build_index_on_cooled_data_resource'"
    sql """
        CREATE RESOURCE "build_index_on_cooled_data_resource"
        PROPERTIES (
            "type" = "s3",
            "s3.endpoint" = "${getS3Endpoint()}",
            "s3.region" = "${getS3Region()}",
            "s3.bucket" = "${getS3BucketName()}",
            "s3.root.path" = "${rootPath}",
            "s3.access_key" = "${getS3AK()}",
            "s3.secret_key" = "${getS3SK()}",
            "s3.connection.maximum" = "50",
            "s3.connection.request.timeout" = "3000",
            "s3.connection.timeout" = "1000"
        )
    """
    sql """
        CREATE STORAGE POLICY build_index_on_cooled_data_policy
        PROPERTIES (
            "storage_resource" = "build_index_on_cooled_data_resource",
            "cooldown_ttl" = "1"
        )
    """
    sql """
        CREATE TABLE build_index_on_cooled_data (
            id INT,
            title TEXT
        )
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES (
            "replication_num" = "1",
            "disable_auto_compaction" = "true",
            "storage_policy" = "build_index_on_cooled_data_policy"
        )
    """
    sql "INSERT INTO build_index_on_cooled_data VALUES (1, 'cold apple'), (2, 'cold banana')"

    // The data is cooled down once no data is left on local disk.
    def cooled = false
    for (int i = 0; i < 120 && !cooled; i++) {
        def data = sql_return_maparray("SHOW DATA FROM build_index_on_cooled_data").find {
            it.TableName == "build_index_on_cooled_data"
        }
        logger.info("cooldown progress: ${data}")
        cooled = data.Size.startsWith("0") && !data.RemoteSize.startsWith("0")
        if (!cooled) {
            sleep(5000)
        }
    }
    assertTrue(cooled, "data was not cooled down to remote storage")

    sql """
        CREATE INDEX idx_title ON build_index_on_cooled_data(title)
        USING INVERTED PROPERTIES("parser" = "english")
    """
    sql "BUILD INDEX idx_title ON build_index_on_cooled_data"

    def job = null
    for (int i = 0; i < 300; i++) {
        job = sql_return_maparray("""
            SHOW BUILD INDEX WHERE TableName = "build_index_on_cooled_data"
            ORDER BY CreateTime DESC LIMIT 1
        """)[0]
        // The FE sets a cancelled job's state before its message, so wait for the message too.
        if (job.State == "FINISHED" || (job.State == "CANCELLED" && job.Msg)) {
            break
        }
        sleep(1000)
    }
    logger.info("build index job: ${job}")
    assertEquals("CANCELLED", job.State)
    assertTrue(job.Msg.contains("cooled down to remote storage"), job.Msg)

    // The cooled data stays queryable without the index.
    order_qt_match_cooled "SELECT id FROM build_index_on_cooled_data WHERE title MATCH_ANY 'apple'"
}
