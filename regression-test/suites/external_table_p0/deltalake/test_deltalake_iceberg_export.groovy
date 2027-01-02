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

import groovy.json.JsonSlurper

suite("test_deltalake_iceberg_export", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_iceberg_export", "m9_export")
    support.withSpark("m9_export") { reference, actions ->
        sql "drop table if exists plain_table"
        sql "create table plain_table (id int)"
        test {
            sql "alter table plain_table execute export_iceberg()"
            exception "requires icebergCompatV2 or icebergCompatV3"
        }
        sql "drop table if exists shared_data"
        sql """create table shared_data (id int, payload string, p string) partition by list(p) ()
               properties ('delta.columnMapping.mode'='name', 'delta.enableIcebergCompatV2'='true')"""
        sql "insert into shared_data values (1, 'first', 'a'), (2, 'second', 'b')"
        def checkPartitionStats = { String name ->
            def initial = actions(name, 0).find { it.metaData }.metaData
            def fields = new JsonSlurper().parseText(initial.schemaString).fields
            String p = fields.find { it.name == 'p' }.metadata['delta.columnMapping.physicalName']
            String id = fields.find { it.name == 'id' }.metadata['delta.columnMapping.physicalName']
            def adds = actions(name, 1).findAll { it.add }.collect { it.add }
            assertTrue(!adds.isEmpty())
            adds.each { file ->
                assertTrue(file.partitionValues.containsKey(p))
                def stats = new JsonSlurper().parseText(file.stats)
                ['minValues', 'maxValues', 'nullCount'].each { key ->
                    assertTrue(stats[key].containsKey(id))
                    assertFalse(stats[key].containsKey(p))
                }
            }
        }
        checkPartitionStats("shared_data")
        sql "alter table shared_data rename column payload new_payload"
        String source = "delta.`${support.warehouse}/m9_export/shared_data`"
        def version = { sql('select max(version) from `shared_data$history`')[0][0].toString() }
        def read = { path ->
            String json = reference("select value from text.`${path}`").collect { it[0] }.join('\n')
            new JsonSlurper().parseText(json)
        }
        def export = {
            String before = version()
            def result = sql("alter table shared_data execute export_iceberg()")
            assertEquals(1, result.size())
            assertEquals(before, result[0][0].toString())
            assertEquals(before, version())
            String path = result[0][2]
            assertTrue(path.contains("/shared_data/_delta_log/_iceberg/${before}-"))
            def metadata = read(path)
            assertEquals(2, metadata['format-version'])
            assertEquals('false', metadata.properties['gc.enabled'])
            assertEquals(before, metadata.properties['delta.source.version'])
            assertEquals(['id', 'new_payload', 'p'], metadata.schemas[0].fields.collect { it.name })
            assertEquals(['p'], metadata['partition-specs'][0].fields.collect { it.name })
            assertEquals(result[0][1].toString(), metadata.snapshots[0].summary['total-data-files'])
            return [path, metadata]
        }
        def first = export()
        assertEquals('2', first[1].snapshots[0].summary['total-records'])
        sql "insert into shared_data values (3, 'third', 'a')"
        def second = export()
        assertTrue(first[0] != second[0])
        assertEquals('3', second[1].snapshots[0].summary['total-records'])
        assertEquals(first[1], read(first[0]))
        assertSparkDorisResultEquals(reference("select id, new_payload, p from ${source} order by id"),
                sql("select id, new_payload, p from shared_data order by id"))

        // V2 rewrites retain Delta's hidden row tracking columns without exposing them to Iceberg.
        sql "drop table if exists v2_tracked"
        sql """create table v2_tracked (id int, payload string)
               properties ('delta.columnMapping.mode'='name', 'delta.enableIcebergCompatV2'='true',
                           'delta.enableRowTracking'='true')"""
        sql "insert into v2_tracked values (1, 'before'), (2, 'survivor')"
        sql "update v2_tracked set payload = 'after' where id = 1"
        def checkTracked = {
            def result = sql("alter table v2_tracked execute export_iceberg()")
            def metadata = read(result[0][2])
            assertEquals(2, metadata['format-version'])
            assertEquals(['id', 'payload'], metadata.schemas[0].fields.collect { it.name })
            assertEquals('2', metadata.snapshots[0].summary['total-records'])
            String expected = "select * from values (1,'after'), (2,'survivor') as t(id,payload) order by id"
            assertSparkDorisResultEquals(reference(expected),
                    sql("select id, payload from v2_tracked order by id"))
        }
        checkTracked()
        def compacted = sql("alter table v2_tracked execute optimize()")
        assertTrue((compacted[0][2] as long) >= 2)
        checkTracked()

        // IcebergCompatV3 end-to-end: DEFAULT, DV DELETE, UPDATE post-images, Puffin DV export, and OPTIMIZE rewrite.
        sql "drop table if exists v3_shared"
        sql """create table v3_shared (id int, label string default 'init', p string) partition by list(p) ()
               properties ('delta.columnMapping.mode'='name', 'delta.enableIcebergCompatV3'='true',
                           'delta.enableDeletionVectors'='true')"""
        // Keep row 4 in the original file. Deleting 2 and updating 1 would otherwise retire the
        // entire file, leaving no live deletion vector for the snapshot to translate.
        sql "insert into v3_shared (id, p) values (1, 'a'), (2, 'a'), (3, 'b'), (4, 'a')"
        checkPartitionStats("v3_shared")
        sql "delete from v3_shared where id = 2"
        sql "update v3_shared set label = 'updated' where id = 1"
        String v3Source = "delta.`${support.warehouse}/m9_export/v3_shared`"
        def v3BeforeOpt = sql("alter table v3_shared execute export_iceberg()")
        assertEquals(1, v3BeforeOpt.size())
        def v3Meta = read(v3BeforeOpt[0][2])
        assertEquals(3, v3Meta['format-version'])
        assertTrue((v3Meta.snapshots[0].summary['total-delete-files'] as int) >= 1)
        assertEquals('2', v3Meta.snapshots[0].summary['total-position-deletes'])
        sql "alter table v3_shared execute optimize('max_deleted_rows_ratio'='0.0')"
        def v3AfterOpt = sql("alter table v3_shared execute export_iceberg()")
        def v3OptMeta = read(v3AfterOpt[0][2])
        assertEquals(3, v3OptMeta['format-version'])
        assertEquals('0', v3OptMeta.snapshots[0].summary['total-delete-files'])
        assertSparkDorisResultEquals(reference("select id, label, p from ${v3Source} order by id"),
                sql("select id, label, p from v3_shared order by id"))

        // Non-root privilege check: export_iceberg requires both ALTER and unfiltered SELECT.
        String exportUser = "delta_iceberg_exporter"
        String qualifiedTable = "delta_iceberg_export.m9_export.shared_data"
        sql "drop user if exists ${exportUser}"
        try {
            sql "create user ${exportUser}"
            sql "grant select_priv on internal.`${context.config.defaultDb}`.* to ${exportUser}"
            sql "grant alter_priv on ${qualifiedTable} to ${exportUser}"
            if (isCloudMode()) {
                def clusters = sql "show clusters"
                sql "grant usage_priv on cluster `${clusters[0][0]}` to ${exportUser}"
            }
            connect(exportUser, "", context.config.jdbcUrl) {
                test {
                    sql "alter table ${qualifiedTable} execute export_iceberg()"
                    exception "SELECT"
                }
            }
            sql "grant select_priv on ${qualifiedTable} to ${exportUser}"
            connect(exportUser, "", context.config.jdbcUrl) {
                def allowed = sql("alter table ${qualifiedTable} execute export_iceberg()")
                assertEquals(1, allowed.size())
            }
        } finally {
            sql "drop user if exists ${exportUser}"
        }
    }
}
