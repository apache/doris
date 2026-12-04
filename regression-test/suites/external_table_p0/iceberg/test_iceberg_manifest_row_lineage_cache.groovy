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

import com.amazonaws.auth.AWSStaticCredentialsProvider
import com.amazonaws.auth.BasicAWSCredentials
import com.amazonaws.client.builder.AwsClientBuilder.EndpointConfiguration
import com.amazonaws.services.s3.AmazonS3ClientBuilder
import groovy.json.JsonSlurper
import org.apache.avro.file.DataFileStream
import org.apache.avro.generic.GenericDatumReader

suite("test_iceberg_manifest_row_lineage_cache", "p0,external,iceberg,external_docker,external_docker_iceberg") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }

    String externalEnvIp = context.config.otherConfigs.get("externalEnvIp")
    String restPort = context.config.otherConfigs.get("iceberg_rest_uri_port")
    String minioPort = context.config.otherConfigs.get("iceberg_minio_port")
    String writerCatalog = "manifest_lineage_writer"
    String warmCatalog = "manifest_lineage_warm"
    String coldCatalog = "manifest_lineage_cold"
    String dbName = "manifest_row_lineage_cache_db"
    def catalogs = [writerCatalog, warmCatalog, coldCatalog]
    def oldBatchMode = sql("show variables like 'enable_external_table_batch_mode'")[0][1]
    def oldBatchSize = sql("show variables like 'num_files_in_batch_mode'")[0][1]
    def minio = AmazonS3ClientBuilder.standard()
            .withEndpointConfiguration(new EndpointConfiguration("http://${externalEnvIp}:${minioPort}", "us-east-1"))
            .withPathStyleAccessEnabled(true)
            .withCredentials(new AWSStaticCredentialsProvider(new BasicAWSCredentials("admin", "password")))
            .build()

    def manifestState = { table ->
        def connection = new URL("http://${externalEnvIp}:${restPort}/v1/namespaces/${dbName}/tables/${table}")
                .openConnection()
        connection.connectTimeout = 10000
        connection.readTimeout = 10000
        def metadata
        try {
            metadata = connection.inputStream.withCloseable { new JsonSlurper().parse(it).metadata }
        } finally {
            connection.disconnect()
        }
        def snapshot = metadata.snapshots.find { it['snapshot-id'] == metadata['current-snapshot-id'] }
        assertTrue(snapshot != null)
        def location = new URI(snapshot['manifest-list'].toString())
        Map inheritedIds = [:]
        // Read the committed descriptor independently of Doris's parsed-manifest cache and metadata scanner.
        minio.getObject(location.host, location.path.substring(1)).withCloseable { object ->
            new DataFileStream(object.objectContent, new GenericDatumReader()).withCloseable { reader ->
                reader.each { record ->
                    inheritedIds[record.get('manifest_path').toString()] =
                            record.schema.getField('first_row_id') == null ? null : record.get('first_row_id')
                }
            }
        }
        return [snapshotId: metadata['current-snapshot-id'], firstRowIds: inheritedIds]
    }

    def assertCacheHit = { query ->
        String plan = sql("explain verbose ${query}").collect { it[0] }.join("\n")
        def stats = plan =~ /manifest cache: hits=(\d+), misses=(\d+), failures=(\d+)/
        assertTrue(stats.find(), plan)
        assertTrue(stats.group(1).toLong() > 0, plan)
        assertEquals(0L, stats.group(3).toLong())
    }

    def refresh = { catalog, table -> sql "refresh table ${catalog}.${dbName}.${table}" }
    def lineage = { catalog, table, suffix = "" ->
        return sql("""select id, _row_id, _last_updated_sequence_number
            from ${catalog}.${dbName}.${table}${suffix} order by id""")
    }
    def assertSdkMatches = { table ->
        refresh(writerCatalog, table)
        def expected = lineage(writerCatalog, table)
        [warmCatalog, coldCatalog].each { catalog ->
            refresh(catalog, table)
            assertEquals(expected, lineage(catalog, table))
        }
        return expected.collectEntries { row ->
            [(row[0].toString().toInteger()): [row[1].toString().toLong(), row[2].toString().toLong()]]
        }
    }

    try {
        catalogs.each { catalog ->
            sql "drop catalog if exists ${catalog}"
            sql """create catalog ${catalog} properties (
                'type' = 'iceberg',
                'iceberg.catalog.type' = 'rest',
                'uri' = 'http://${externalEnvIp}:${restPort}',
                's3.access_key' = 'admin',
                's3.secret_key' = 'password',
                's3.endpoint' = 'http://${externalEnvIp}:${minioPort}',
                's3.region' = 'us-east-1',
                'meta.cache.iceberg.manifest.enable' = '${catalog != writerCatalog}'
            )"""
        }
        sql "create database if not exists ${writerCatalog}.${dbName}"
        sql "set num_files_in_batch_mode = 1"

        ["parquet", "orc"].each { format ->
            String tableName = "upgrade_${format}"
            String writer = "${writerCatalog}.${dbName}.${tableName}"
            String warm = "${warmCatalog}.${dbName}.${tableName}"
            String cold = "${coldCatalog}.${dbName}.${tableName}"
            sql "drop table if exists ${writer}"
            sql """create table ${writer} (id int, value int)
                properties ('format-version' = '2', 'write.format.default' = '${format}',
                    'commit.manifest-merge.enabled' = 'false',
                    'write.update.mode' = 'merge-on-read', 'write.merge.mode' = 'merge-on-read')"""
            sql "insert into ${writer} values (1, 10), (2, 20), (3, 30)"
            def oldState = manifestState(tableName)
            def oldSnapshot = oldState.snapshotId
            assertTrue(!oldState.firstRowIds.isEmpty())
            oldState.firstRowIds.values().each { id -> assertTrue(id == null) }

            refresh(warmCatalog, tableName)
            sql "set enable_external_table_batch_mode = false"
            String warmQuery = "select id, value from ${warm} order by id"
            sql warmQuery
            assertCacheHit(warmQuery)

            // Writing through a separate catalog leaves the warmed parsed-manifest cache intact.
            sql "alter table ${writer} set ('format-version' = '3')"
            refresh(warmCatalog, tableName)
            "qt_${format}_property_only"("""select id, _row_id, _last_updated_sequence_number
                from ${warm} order by id""")
            sql "insert into ${writer} values (4, 40), (5, 50)"
            def newState = manifestState(tableName)
            assertTrue(newState.firstRowIds.keySet().containsAll(oldState.firstRowIds.keySet()),
                    "the trigger requires reusing the pre-upgrade physical manifest")
            oldState.firstRowIds.keySet().each { path -> assertTrue(newState.firstRowIds[path] != null) }

            [false, true].each { batchMode ->
                sql "set enable_external_table_batch_mode = ${batchMode}"
                refresh(warmCatalog, tableName)
                "qt_${format}_upgraded_${batchMode}"("""select id,
                    _row_id is not null, _last_updated_sequence_number is not null
                    from ${warm} order by id""")
                assertEquals(lineage(writerCatalog, tableName), lineage(warmCatalog, tableName))
                if (!batchMode) {
                    assertCacheHit("select id, _row_id from ${warm} order by id")
                }
            }

            // Batch mode bypasses the parsed-manifest cache; warm and verify the V3 cache before history reads.
            sql "set enable_external_table_batch_mode = false"
            refresh(coldCatalog, tableName)
            lineage(coldCatalog, tableName)
            assertCacheHit("select id, _row_id from ${cold} order by id")
            [warm, cold].eachWithIndex { table, index ->
                "qt_${format}_historical_${index}"("""select id, _row_id,
                    _last_updated_sequence_number from ${table}
                    for version as of ${oldSnapshot} order by id""")
            }
            Map before = assertSdkMatches(tableName)

            sql "update ${warm} set value = value + 1 where id = 1"
            Map updated = assertSdkMatches(tableName)
            assertEquals(before[1][0], updated[1][0])
            assertTrue(updated[1][1] > before[1][1])
            [2, 3, 4, 5].each { id -> assertEquals(before[id], updated[id]) }

            sql """merge into ${warm} t using
                (select 2 as id, 22 as value union all select 6, 60) s
                on t.id = s.id
                when matched then update set value = s.value
                when not matched then insert (id, value) values (s.id, s.value)"""
            Map merged = assertSdkMatches(tableName)
            assertEquals(updated[2][0], merged[2][0])
            assertTrue(merged[2][1] > updated[2][1])
            [1, 3, 4, 5].each { id -> assertEquals(updated[id], merged[id]) }
            "qt_${format}_after_dml"("""select id, value, _row_id is not null,
                _last_updated_sequence_number is not null from ${warm} order by id""")
        }
    } finally {
        minio.shutdown()
        sql "set enable_external_table_batch_mode = ${oldBatchMode}"
        sql "set num_files_in_batch_mode = ${oldBatchSize}"
    }
}
