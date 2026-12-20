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

import groovy.json.JsonOutput

suite("test_mongodb_uuid", "p0,external") {
    if (!"true".equalsIgnoreCase(context.config.otherConfigs.get("enableMongoDBNativeTest"))) {
        return
    }
    def col = { String name, String type, List path = null ->
        [name:name, path:path ?: [name], doris_type:type]
    }
    List fields = [col("id","INT",["_id"]), col("u","UUID"), col("items","ARRAY<UUID>"),
        col("nested","STRUCT<u:UUID,items:ARRAY<UUID>>"),
        col("raw","VARBINARY"), col("legacy","VARBINARY")]
    fields.find { it.name == "raw" }.subtype = 0
    fields.find { it.name == "legacy" }.subtype = 3
    Map manifest = ["uuid_transport.uuid_values":[columns:fields],
        "uuid_transport.uuid_mixed":[columns:fields.take(2)],
        "uuid_transport.uuid_nested_mixed":[columns:[fields[0],fields[2],fields[3]]]]
    def quote = { value -> "'${value.toString().replace("\\", "\\\\").replace("'", "\\'")}'" }
    for (String policy : ["error", "null"]) {
        sql "DROP CATALOG IF EXISTS uuid_mongo_${policy}"
        Map properties = ['type':'mongodb',
            'mongodb.uri':"mongodb://${context.config.otherConfigs.get('externalEnvIp')}:${context.config.otherConfigs.get('mongodb_port')}",
            'mongodb.username':context.config.otherConfigs.get('mongodb_user'),
            'mongodb.password':context.config.otherConfigs.get('mongodb_password'),
            'mongodb.databases':'uuid_transport', 'mongodb.type_mismatch':policy,
            'mongodb.schema':JsonOutput.toJson(manifest)]
        sql "CREATE CATALOG uuid_mongo_${policy} PROPERTIES (${properties.collect { k,v -> "${quote(k)}=${quote(v)}" }.join(',')})"
    }
    order_qt_desc "DESC uuid_mongo_error.uuid_transport.uuid_values"
    for (boolean enabled : [false, true]) {
        sql "SET enable_mongodb_predicate_pushdown=${enabled}"
        sql "SET enable_mongodb_projection_pushdown=${enabled}"
        "qt_values_${enabled}" """SELECT id,u,items,nested,hex(raw),hex(legacy)
            FROM uuid_mongo_error.uuid_transport.uuid_values ORDER BY id"""
        "qt_mixed_${enabled}" "SELECT id,u FROM uuid_mongo_null.uuid_transport.uuid_mixed ORDER BY id"
        "qt_rollback_${enabled}" """SELECT id,items,nested
            FROM uuid_mongo_null.uuid_transport.uuid_nested_mixed ORDER BY id"""
        "qt_residual_${enabled}" """SELECT id,u FROM uuid_mongo_null.uuid_transport.uuid_mixed
            WHERE u = CAST('00112233-4455-6677-8899-aabbccddeeff' AS UUID) ORDER BY id LIMIT 1"""
        "qt_range_${enabled}" """SELECT id,u FROM uuid_mongo_error.uuid_transport.uuid_values
            WHERE u > CAST('80000000-0000-0000-0000-000000000000' AS UUID) ORDER BY id LIMIT 1"""
    }
    test {
        sql "SELECT u FROM uuid_mongo_error.uuid_transport.uuid_mixed"
        exception "UUID"
    }
    test {
        sql "SELECT items FROM uuid_mongo_error.uuid_transport.uuid_nested_mixed"
        exception "UUID"
    }
}
