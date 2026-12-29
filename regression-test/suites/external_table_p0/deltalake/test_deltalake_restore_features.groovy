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

suite("test_deltalake_restore_features", "p0,external,deltalake,external_docker") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableDeltaLakeTest"))) {
        return
    }
    def support = this.evaluate(new File(context.file.parentFile, "fixtures/delete_support.groovy")).newInstance(delegate)
    support.filesystem("delta_restore_features", "m6_features")
    support.withSpark("m6_features") { reference, actions ->
        String root = support.warehouse + "/m6_features"
        sql "drop table if exists append_history"
        sql "create table append_history (id int) properties ('delta.appendOnly'='true')"
        sql "insert into append_history values (1)"
        test {
            sql 'alter table append_history execute restore("version"="0")'
            exception "SET PROPERTIES"
        }
        sql """alter table append_history set ("delta.appendOnly"="false")"""
        sql "insert overwrite table append_history values (2)"
        sql 'alter table append_history execute restore("version"="1")'
        qt_append "select * from append_history"
        assertSparkDorisResultEquals(reference("select * from delta.`${root}/append_history`"),
                sql("select * from append_history"))
        def restored = actions("append_history", 4L)
        assertEquals("true", restored.find { it.metaData }.metaData.configuration['delta.appendOnly'])
        assertTrue(restored.find { it.remove }.remove.dataChange)
        test {
            sql 'alter table append_history execute restore("version"="4")'
            exception "delta.appendOnly=true"
        }

        sql "drop table if exists mapped"
        String mapped = "delta.`${root}/mapped`"
        reference("create table ${mapped} using delta as select 1 as id")
        reference("alter table ${mapped} set tblproperties ('delta.columnMapping.mode'='name')")
        reference("alter table ${mapped} add columns (extra int)")
        sql "refresh catalog delta_restore_features"
        sql 'alter table mapped execute restore("version"="0")'
        def config = actions("mapped", 3L).find { it.metaData }.metaData.configuration
        assertEquals("2", config["delta.columnMapping.maxColumnId"])
        assertFalse(config.containsKey("delta.columnMapping.mode"))
        reference("insert into ${mapped} values (2)")
        reference("alter table ${mapped} add columns (new_col int)")
        sql "refresh table mapped"
        order_qt_mapping "select * from mapped"

        sql "drop table if exists tracked"
        sql """create table tracked (id int) properties ('delta.enableRowTracking'='true',
               'delta.enableDeletionVectors'='true','delta.enableChangeDataFeed'='true',
               'delta.enableInCommitTimestamps'='true')"""
        sql "insert into tracked values (1),(2),(3)"
        String tracked = "delta.`${root}/tracked`"
        String ids = "select id,_metadata.row_id,_metadata.row_commit_version from ${tracked} order by id"
        def original = reference(ids)
        reference("delete from ${tracked} where id=2")
        sql 'alter table tracked execute restore("version"="1")'
        assertEquals(original, reference(ids))
        def commit = actions("tracked", 3L)
        assertTrue(commit.find { it.remove }.remove.deletionVector != null)
        assertTrue(commit.find { it.commitInfo }.commitInfo.inCommitTimestamp >
                actions("tracked", 2L).find { it.commitInfo }.commitInfo.inCommitTimestamp)
        qt_dv """select id,_change_type from table_changes('table'='delta_restore_features.m6_features.tracked',
                'start_version'='3','end_version'='3') order by id"""
    }
}
