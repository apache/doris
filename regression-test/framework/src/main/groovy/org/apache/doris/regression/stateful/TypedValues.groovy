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

package org.apache.doris.regression.stateful

/** Closed type vocabulary shared by the SQL and Arrow generators and the read oracle. */
class TypedValues {
    static final Map TYPES = [
        boolean:'BOOLEAN', tinyint:'TINYINT', smallint:'SMALLINT', int:'INT', bigint:'BIGINT',
        float:'FLOAT', double:'DOUBLE', decimal:'DECIMAL(30,6)', string:'STRING', date:'DATE',
        timestamp:'DATETIME(6)', array:'ARRAY<INT>', map:'MAP<STRING,INT>',
        struct:'STRUCT<code:INT,label:STRING>', matrix:'ARRAY<ARRAY<INT>>',
        records:'ARRAY<STRUCT<code:INT,label:STRING>>', arraysByKey:'MAP<STRING,ARRAY<INT>>',
        maps:'ARRAY<MAP<STRING,INT>>', recordsByKey:'MAP<STRING,STRUCT<code:INT,label:STRING>>',
        payload:'STRUCT<items:ARRAY<INT>,attrs:MAP<STRING,INT>>',
        nested:'STRUCT<child:STRUCT<code:INT,label:STRING>>', binary:'VARBINARY',
        mapsByKey:'MAP<STRING,MAP<STRING,INT>>', deep:'MAP<STRING,ARRAY<STRUCT<code:INT,label:STRING>>>',
        prices:'ARRAY<DECIMAL(30,6)>', dates:'ARRAY<DATE>', times:'ARRAY<DATETIME(6)>',
        mixed:'STRUCT<flag:BOOLEAN,amount:DECIMAL(30,6),dayval:DATE>'
    ]
    static final Map ELEMENT = [array:'int', matrix:'array', records:'struct', maps:'map',
                                prices:'decimal', dates:'date', times:'timestamp']
    static final Map VALUE = [map:'int', arraysByKey:'array', recordsByKey:'struct',
                              mapsByKey:'map', deep:'records']
    static final Map FIELDS = [struct:[code:'int',label:'string'], payload:[items:'array',attrs:'map'],
                               nested:[child:'struct'], mixed:[flag:'boolean',amount:'decimal',dayval:'date']]

    // Slots distinguish an absent parent, an empty collection and a present parent with null children.
    static def sample(String type, int slot) {
        if (!slot) { return null }
        if (ELEMENT[type]) {
            if (slot == 1) { return [] }
            if (slot == 2) { return [null] }
            def item = sample(ELEMENT[type], slot)
            return [item, slot == 3 ? null : sample(ELEMENT[type], 1), item]
        }
        if (VALUE[type]) {
            if (slot == 1) { return [:] }
            if (slot == 2) { return [k:null] }
            return [k:sample(VALUE[type], slot), z:slot == 3 ? null : sample(VALUE[type], 1)]
        }
        if (FIELDS[type]) {
            return FIELDS[type].collectEntries { key, child ->
                [(key):sample(child, slot == 2 ? 0 : slot)]
            }
        }
        switch (type) {
            case 'boolean': return slot % 2 == 0
            case 'tinyint': return [0,-128,127,0,-1,1,42,-42][slot]
            case 'smallint': return [0,-32768,32767,0,-1,1,1000,-1000][slot]
            case 'int': return [0,Integer.MIN_VALUE,Integer.MAX_VALUE,0,-1,1,42,-42][slot]
            case 'bigint': return [0,Long.MIN_VALUE,Long.MAX_VALUE,0,-1,1,4294967297L,-4294967297L][slot]
            case 'float':
            case 'double': return [0,-0.125,0.0,0.125,1.25,-1024.5,65536.25,8192.75][slot]
            case 'decimal': return ['','-999999999999999999999999.999999','999999999999999999999999.999999',
                                    '0.000000','-0.000001','0.000001','42.250000','-42.125000'][slot]
            case 'string': return [null,'','x','two words','数据🌊',' trailing ','e\u0301','x' * 257][slot]
            case 'binary': return [null,'','00','FF','004100','DEADBEEF','010203','7F80'][slot]
            case 'date': return ['','1969-12-31','1970-01-01','2000-02-29','2024-02-29',
                                 '1900-03-01','2038-01-19','2100-03-01'][slot]
            case 'timestamp': return sample('date', slot) + ' 12:34:56.123456'
            default: throw new IllegalArgumentException("Unknown type $type")
        }
    }

    static String ddl(String type, boolean spark) {
        spark ? TYPES[type].replace('DATETIME(6)', 'TIMESTAMP_NTZ').replace('VARBINARY','BINARY') : TYPES[type]
    }

    static String literal(String type, def value, boolean spark) {
        String expression
        if (value == null) {
            expression = 'NULL'
        } else if (type == 'binary') {
            expression = "unhex('$value')"
        } else if (ELEMENT[type]) {
            expression = 'array(' + value.collect { literal(ELEMENT[type], it, spark) }.join(',') + ')'
        } else if (VALUE[type]) {
            expression = 'map(' + value.collect { k,v -> "'$k'," + literal(VALUE[type], v, spark) }.join(',') + ')'
        } else if (FIELDS[type]) {
            expression = 'named_struct(' + FIELDS[type].collect { k,t -> "'$k'," + literal(t, value[k], spark) }.join(',') + ')'
        } else {
            expression = "'$value'"
        }
        "CAST($expression AS ${ddl(type, spark)})"
    }

    // Flatten every generated element, including key presence and parent validity. Neither
    // JSON field order nor an engine's string representation of nested values is a contract.
    static List project(String type, String col, def value, List expressions) {
        def cell = { String expr, expected ->
            expressions << expr
            expected
        }
        if (ELEMENT[type]) {
            List result = [cell("cardinality($col)", value?.size())]
            3.times { i ->
                result += project(ELEMENT[type], "element_at($col,${i + 1})", value == null ? null : value[i], expressions)
            }
            return result
        }
        if (VALUE[type]) {
            List result = [cell("cardinality($col)", value?.size())]
            ['k','z'].each { key ->
                result << cell("if(map_contains_key($col,'$key'),1,0)", value?.containsKey(key) ? 1 : 0)
                result += project(VALUE[type], "element_at($col,'$key')", value == null ? null : value[key], expressions)
            }
            return result
        }
        if (FIELDS[type]) {
            List result = [cell("if($col IS NULL,1,0)", value == null ? 1 : 0)]
            FIELDS[type].each { key, child ->
                result += project(child, "struct_element($col,'$key')", value == null ? null : value[key], expressions)
            }
            return result
        }
        switch (type) {
            case 'boolean': return [cell("cast($col as int)", value == null ? null : (value ? 1 : 0))]
            case 'float':
            case 'double': return [cell("cast($col as double)", value == null ? null : value as double)]
            case 'binary': return [cell("hex($col)", value)]
            case 'string': return [cell("hex($col)", value == null ? null : value.getBytes('UTF-8').encodeHex().toString().toUpperCase(Locale.ROOT))]
            case 'date':
            case 'timestamp':
            case 'decimal': return [cell("cast($col as string)", value)]
            default: return [cell(col, value)]
        }
    }
}
