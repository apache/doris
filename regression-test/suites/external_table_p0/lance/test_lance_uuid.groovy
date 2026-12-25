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

suite("test_lance_uuid", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableIcebergTest"))) {
        return
    }
    String host = context.config.otherConfigs.get("externalEnvIp")
    String port = context.config.otherConfigs.get("iceberg_minio_port")
    // Built by lance_build_uuid.py using canonical and metadata-only Arrow inputs.
    sql "DROP CATALOG IF EXISTS uuid_lance"
    sql """CREATE CATALOG uuid_lance PROPERTIES(
        'type'='lance', 'lance.catalog.type'='filesystem', 'warehouse'='s3://warehouse/lance_uuid',
        's3.endpoint'='http://${host}:${port}', 's3.access_key'='admin', 's3.secret_key'='password',
        's3.region'='us-east-1', 'use_path_style'='true')"""
    for (String name : ["uuid_canonical", "uuid_metadata"]) {
        String tvf = """s3('uri'='s3://warehouse/lance_uuid/${name}.lance', 'format'='lance',
            's3.endpoint'='http://${host}:${port}', 's3.access_key'='admin', 's3.secret_key'='password',
            's3.region'='us-east-1', 'use_path_style'='true')"""
        for (String route : ["catalog", "tvf"]) {
            String source = route == "catalog" ? "uuid_lance.`default`.${name}" : tvf
            "order_qt_desc_${name}_${route}" (route == "catalog" ? "DESC ${source}" : "DESC FUNCTION ${source}")
            "qt_values_${name}_${route}" """SELECT id,u,items,payload,lookup,hex(raw)
                FROM ${source} ORDER BY id"""
            "qt_nulls_${name}_${route}" """SELECT id,items IS NULL,size(items),
                payload IS NULL,struct_element(payload,'u') IS NULL,
                lookup IS NULL,map_size(lookup) FROM ${source} ORDER BY id"""
            "qt_range_${name}_${route}" """SELECT id,u FROM ${source}
                WHERE u >= CAST('80000000-0000-0000-0000-000000000000' AS UUID) ORDER BY id LIMIT 1"""
        }
    }
    sql "DROP TABLE IF EXISTS uuid_lance.`default`.uuid_created"
    sql """CREATE TABLE uuid_lance.`default`.uuid_created
        (id INT, u UUID, a ARRAY<UUID>, s STRUCT<u:UUID>, m MAP<STRING,UUID>) ENGINE=LANCE"""
    qt_created_schema "DESC uuid_lance.`default`.uuid_created"
    test {
        sql "ALTER TABLE uuid_lance.`default`.uuid_created ADD COLUMN v UUID"
        exception "not supported for Lance ADD COLUMN"
    }
    test {
        sql "ALTER TABLE uuid_lance.`default`.uuid_created MODIFY COLUMN u STRING"
        exception "cannot change a UUID extension type"
    }
    sql "DROP TABLE IF EXISTS uuid_lance_copy"
    sql """CREATE TABLE uuid_lance_copy(id INT,u UUID,a ARRAY<UUID>,s STRUCT<u:UUID>,m MAP<STRING,UUID>)
        DISTRIBUTED BY HASH(id) BUCKETS 1 PROPERTIES('replication_num'='1')"""
    sql "INSERT INTO uuid_lance_copy SELECT id,u,items,payload,lookup FROM uuid_lance.`default`.uuid_canonical"
    qt_copy "SELECT * FROM uuid_lance_copy ORDER BY id"
}
