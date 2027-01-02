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

suite("test_deltalake_collations", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_binary_comparison", "m9_collation", support.warehouse, true)
    support.withSpark("m9_collation") { reference, actions ->
        sql "drop table if exists strings_by_byte"
        sql """create table strings_by_byte (id int, label string, ordinary string)
               properties ('deltalake.column_collation.label'='spark.UTF8_LCASE')"""
        def initial = actions("strings_by_byte", 0)
        assertTrue(initial.find { it.protocol }.protocol.writerFeatures.contains("collations"))
        def metadata = initial.find { it.metaData }.metaData
        def fields = new JsonSlurper().parseText(metadata.schemaString).fields
        assertEquals("SPARK.UTF8_LCASE", fields[1].metadata.__COLLATIONS.label)
        assertFalse(metadata.configuration.containsKey("deltalake.column_collation.label"))
        sql "insert into strings_by_byte values (1, 'Z', 'Z'), (2, 'a', 'a'), (3, null, null)"
        sql "insert into strings_by_byte values (4, 'A', 'A'), (5, 'ä', 'ä'), (6, 'z', 'z')"
        [1, 2].each { version ->
            def files = actions("strings_by_byte", version).findAll { it.add }
            assertTrue(!files.isEmpty())
            files.each { row ->
                def stats = new JsonSlurper().parseText(row.add.stats)
                assertTrue(stats.nullCount.containsKey("label"))
                assertFalse(stats.minValues?.containsKey("label") ?: false)
                assertFalse(stats.maxValues?.containsKey("label") ?: false)
            }
        }
        // The reference column deliberately uses Spark's UTF8_BINARY comparison.
        String data = "(values (1,'Z'), (2,'a'), (3,null), (4,'A'), (5,'ä'), (6,'z')) as t(id, label)"
        ["label = 'A'", "label < 'a'", "label in ('A', 'z')", "label is null", "not (id > 2 or label < 'Z')",
         "label = 'Z' or id = 5"].each { predicate ->
            assertSparkDorisResultEquals(reference("select id, label from ${data} where ${predicate} order by id"),
                    sql("select id, label from strings_by_byte where ${predicate} order by id"))
        }
        sql "delete from strings_by_byte where label = 'A'"
        assertSparkDorisResultEquals(reference("select id, label from ${data} where id <> 4 order by id"),
                sql("select id, label from strings_by_byte order by id"))
        sql "drop table if exists restore_labels"
        sql """create table restore_labels (id int, label string)
               properties ('delta.columnMapping.mode'='name', 'deltalake.column_collation.label'='SPARK.UTF8_LCASE')"""
        sql "insert into restore_labels values (4, 'A'), (2, 'a')"
        sql "alter table restore_labels drop column label"
        support.filesystem("delta_strict_comparison", "m9_collation")
        test {
            sql "select * from strings_by_byte"
            exception "deltalake.collation_mode=utf8_binary"
        }
        // Only the historical schema contains a collated field. Reject before creating a new version.
        test {
            sql "alter table restore_labels execute restore('version'='1')"
            exception "deltalake.collation_mode=utf8_binary"
        }
        sql "use delta_binary_comparison.m9_collation"
        sql "refresh table restore_labels"
        assertEquals(2L, sql('select max(version) from `restore_labels$history`')[0][0] as long)
        sql "alter table restore_labels execute restore('version'='1')"
        def restored = actions("restore_labels", 3).find { it.metaData }.metaData
        assertEquals("SPARK.UTF8_LCASE", new JsonSlurper().parseText(restored.schemaString)
                .fields.find { it.name == "label" }.metadata.__COLLATIONS.label)
        assertSparkDorisResultEquals(reference("select id, label from ${data} where label = 'A' order by id"),
                sql("select id, label from restore_labels where label = 'A' order by id"))
    }
}
