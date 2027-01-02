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

suite('test_schema_change_key_order') {
    sql 'DROP TABLE IF EXISTS sc_date_key_order'
    sql '''
        CREATE TABLE sc_date_key_order (k DATETIME NOT NULL, suffix INT NOT NULL, v BIGINT SUM)
        AGGREGATE KEY(k, suffix) DISTRIBUTED BY HASH(suffix) BUCKETS 1
        PROPERTIES('replication_num' = '1')
    '''
    sql '''
        INSERT INTO sc_date_key_order VALUES
        ('2026-11-17 01:00:00', 2, 1), ('2026-11-17 02:00:00', 1, 2),
        ('2026-11-17 03:00:00', 2, 3), ('2026-11-18 04:00:00', 3, 4)
    '''
    sql 'ALTER TABLE sc_date_key_order MODIFY COLUMN k DATE NOT NULL'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE IndexName='sc_date_key_order' ORDER BY JobId DESC LIMIT 1"
        time 120
    }
    qt_date_keys 'SELECT k, suffix, v FROM sc_date_key_order ORDER BY k, suffix, v'
    qt_date_totals 'SELECT count(*), sum(v) FROM sc_date_key_order'

    sql 'DROP TABLE IF EXISTS sc_numeric_key_order'
    sql '''
        CREATE TABLE sc_numeric_key_order (k VARCHAR(16) NOT NULL, suffix INT NOT NULL, v BIGINT SUM)
        AGGREGATE KEY(k, suffix) DISTRIBUTED BY HASH(suffix) BUCKETS 1
        PROPERTIES('replication_num' = '1')
    '''
    sql '''
        INSERT INTO sc_numeric_key_order VALUES
        ('+1', 2, 2), ('+2', 1, 3), ('1', 2, 4), ('10', 1, 5), ('9', 1, 6)
    '''
    sql 'ALTER TABLE sc_numeric_key_order MODIFY COLUMN k BIGINT NOT NULL'
    waitForSchemaChangeDone {
        sql "SHOW ALTER TABLE COLUMN WHERE IndexName='sc_numeric_key_order' ORDER BY JobId DESC LIMIT 1"
        time 120
    }
    qt_numeric_keys 'SELECT k, suffix, v FROM sc_numeric_key_order ORDER BY k, suffix, v'
    qt_numeric_totals 'SELECT count(*), sum(v) FROM sc_numeric_key_order'
    qt_numeric_range 'SELECT k, suffix, v FROM sc_numeric_key_order WHERE k >= 10 ORDER BY k, suffix, v'
}
