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

suite("test_mariadb_uuid", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableMariaDbUuidTest"))) {
        return
    }
    // Native UUID requires MariaDB >= 10.7 and the MariaDB driver, not the MySQL driver.
    sql "DROP CATALOG IF EXISTS uuid_mariadb"
    sql """CREATE CATALOG uuid_mariadb PROPERTIES(
        'type'='jdbc', 'jdbc_url'='${context.config.otherConfigs.get('mariadbUuidJdbcUrl')}',
        'user'='${context.config.otherConfigs.get('mariadbUuidUser')}',
        'password'='${context.config.otherConfigs.get('mariadbUuidPassword')}',
        'driver_url'='${context.config.otherConfigs.get('mariadbUuidDriverUrl')}',
        'driver_class'='org.mariadb.jdbc.Driver')"""
    sql "CALL execute_stmt('uuid_mariadb', 'DELETE FROM uuid_transport.uuid_values WHERE id IN (10,11)')"
    qt_desc "DESC uuid_mariadb.uuid_transport.uuid_values"
    qt_values "SELECT id,u FROM uuid_mariadb.uuid_transport.uuid_values ORDER BY id"
    qt_version """SELECT id FROM uuid_mariadb.uuid_transport.uuid_ordering
        WHERE UUID_VERSION(u) = 1 ORDER BY id"""
    // These two v1 UUIDs sort by timestamp in MariaDB and by canonical unsigned bytes in Doris.
    qt_range """SELECT id,u FROM uuid_mariadb.uuid_transport.uuid_ordering
        WHERE u > CAST('00000000-ffff-1fff-8000-ffffffffffff' AS UUID) ORDER BY id LIMIT 1"""
    // The integer CASE result hides the two UUID operands from a pre-rendered remote predicate.
    qt_case_range """SELECT id FROM uuid_mariadb.uuid_transport.uuid_case_ordering
        WHERE (CASE WHEN u > v THEN a WHEN id < 0 THEN b ELSE c END) = d ORDER BY id"""
    qt_case_range_limit """SELECT id FROM uuid_mariadb.uuid_transport.uuid_case_ordering
        WHERE id > 0 AND (CASE WHEN u < v THEN a WHEN id < 0 THEN b ELSE c END) = d LIMIT 1"""
    qt_least_uuid """SELECT id FROM uuid_mariadb.uuid_transport.uuid_case_ordering
        WHERE LEAST(u,v) = v ORDER BY id LIMIT 1"""
    qt_greatest_uuid """SELECT id FROM uuid_mariadb.uuid_transport.uuid_case_ordering
        WHERE id > 0 AND GREATEST(u,v) = v ORDER BY id LIMIT 1"""
    qt_between """SELECT id,u FROM uuid_mariadb.uuid_transport.uuid_ordering
        WHERE u BETWEEN CAST('00000000-ffff-1fff-8000-ffffffffffff' AS UUID)
        AND CAST('ffffffff-ffff-1fff-8000-ffffffffffff' AS UUID) ORDER BY id LIMIT 1"""
    qt_equality """SELECT id,u FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE u=CAST('fedcba98-7654-3210-8123-456789abcdef' AS UUID) ORDER BY id LIMIT 1"""
    // MariaDB rejects this version/variant combination; its NULL conversion must not filter Doris rows.
    qt_domain_ne """SELECT id,u FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE u <> CAST('00000000-0000-8000-0100-000000000000' AS UUID) ORDER BY id"""
    qt_domain_not_in """SELECT id FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE u NOT IN (CAST('00000000-0000-8000-0100-000000000000' AS UUID)) ORDER BY id"""
    qt_domain_not_equal """SELECT id FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE NOT (u = CAST('00000000-0000-8000-0100-000000000000' AS UUID)) ORDER BY id"""
    qt_domain_ne_limit """SELECT id FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE u <> CAST('00000000-0000-8000-0100-000000000000' AS UUID) ORDER BY id LIMIT 1"""
    qt_domain_or_null """SELECT id FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE u <> CAST('00000000-0000-8000-0100-000000000000' AS UUID) OR u IS NULL ORDER BY id"""
    qt_domain_boundary """SELECT id FROM uuid_mariadb.uuid_transport.uuid_values
        WHERE u <> CAST('00000000-0000-8000-8000-000000000000' AS UUID) ORDER BY id"""
    sql """INSERT INTO uuid_mariadb.uuid_transport.uuid_values VALUES
        (10,CAST('ffffffff-ffff-ffff-ffff-ffffffffffff' AS UUID)),(11,NULL)"""
    qt_written "SELECT id,u FROM uuid_mariadb.uuid_transport.uuid_values WHERE id IN (10,11) ORDER BY id"
}
