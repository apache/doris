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

/** Shared scalar multiset oracle for histories beginning with id, value, n and pt. */
abstract class RowHistory implements HistoryModel {
    static final List QUERIES = ['filter', 'aggregate', 'project', 'range', 'distinct', 'topN', 'point',
                                 'window', 'nullSafe', 'having', 'semiJoin', 'unionAll']
    List<List> rows = []

    abstract String valueColumn()
    abstract boolean isWide()
    abstract int width()
    abstract String projection(boolean spark)

    List<List> sorted(List input = rows) {
        input.toSorted { a, b ->
            for (int i = 0; i < a.size(); i++) {
                int order = a[i] <=> b[i]
                if (order) {
                    return order
                }
            }
            0
        }
    }

    // SQL and the corresponding projection of the in-memory multiset. The caller supplies the table.
    List query(String kind, String table, boolean spark = false) {
        String v = valueColumn()
        switch (kind) {
            case 'aggregate':
                // Two BIGINT boundary values may overflow a BIGINT sum.
                String operand = wide ? "CAST($v AS LARGEINT)" : v
                return ["SELECT pt,count(*),count($v),sum($operand) FROM $table GROUP BY pt ORDER BY pt",
                        rows.groupBy { it[3] }.sort { a, b -> a.key <=> b.key }.collect { pt, values ->
                            def nonNull = values.collect { it[1] }.findAll { it != null }
                            [pt, values.size(), nonNull.size(), nonNull ? nonNull.sum(0G) : null]
                        }]
            case 'filter':
                return ["SELECT id,pt FROM $table WHERE $v IS NULL OR $v < 0 ORDER BY id,pt",
                        sorted().findAll { it[1] == null || it[1] < 0 }.collect { [it[0],it[3]] }.sort {
                            a, b -> a[0] <=> b[0] ?: a[1] <=> b[1]
                        }]
            case 'project':
                return ["SELECT n,$v FROM $table WHERE pt=1 ORDER BY id,$v NULLS FIRST,n NULLS FIRST",
                        sorted().findAll { it[3] == 1 }.collect { [it[2],it[1]] }]
            case 'range':
                return ["SELECT id,$v,n,pt FROM $table WHERE $v BETWEEN -7 AND 11 AND pt IN (0,1) " +
                        "ORDER BY id,$v,n NULLS FIRST,pt",
                        sorted().findAll { it[1] != null && it[1] >= -7 && it[1] <= 11 && it[3] in [0,1] }
                                .collect { it.take(4) }]
            case 'distinct':
                return ["SELECT DISTINCT pt,id FROM $table ORDER BY pt,id",
                        rows.collect { [it[3],it[0]] }.toSet().sort { a, b -> a[0] <=> b[0] ?: a[1] <=> b[1] }]
            case 'topN':
                return ["SELECT id,$v,n,pt FROM $table ORDER BY id DESC,$v DESC NULLS LAST," +
                        "n DESC NULLS LAST,pt DESC LIMIT 3", sorted().reverse().take(3).collect { it.take(4) }]
            case 'point':
                def key = rows ? rows.last() : [0,null,null,0]
                String partition = key[3] == null ? 'pt IS NULL' : "pt=${key[3]}"
                return ["SELECT $v,n FROM $table WHERE $partition AND id=${key[0]} ORDER BY $v NULLS FIRST,n NULLS FIRST",
                        sorted().findAll { it[3] == key[3] && it[0] == key[0] }.collect { [it[1],it[2]] }]
            case 'window':
                def counts = rows.countBy { it[3] }
                return ["SELECT id,$v,n,pt,count(*) OVER (PARTITION BY pt) FROM $table " +
                        "ORDER BY id,$v NULLS FIRST,n NULLS FIRST,pt",
                        sorted().collect { it.take(4) + [counts[it[3]]] }]
            case 'nullSafe':
                return ["SELECT id,pt FROM $table WHERE $v <=> n ORDER BY id,pt",
                        rows.findAll { it[1] == it[2] }.collect { [it[0],it[3]] }.sort {
                            a, b -> a[0] <=> b[0] ?: a[1] <=> b[1]
                        }]
            case 'having':
                return ["SELECT pt,count(*),count(DISTINCT id) FROM $table GROUP BY pt HAVING count(*)>1 ORDER BY pt",
                        rows.groupBy { it[3] }.findAll { pt, group -> group.size() > 1 }.sort { a,b -> a.key <=> b.key }
                                .collect { pt, group -> [pt,group.size(),group.collect { it[0] }.toSet().size()] }]
            case 'semiJoin':
                def ids = rows.findAll { it[1] == null }.collect { it[0] } as Set
                return ["SELECT a.id,a.pt FROM $table a LEFT SEMI JOIN $table b ON a.id=b.id " +
                        "AND b.$v IS NULL ORDER BY a.id,a.pt",
                        rows.findAll { it[0] in ids }.collect { [it[0],it[3]] }.sort {
                            a,b -> a[0] <=> b[0] ?: a[1] <=> b[1]
                        }]
            case 'unionAll':
                return ["SELECT id,$v,n,pt FROM $table WHERE n IS NULL UNION ALL " +
                        "SELECT id,$v,n,pt FROM $table WHERE n IS NOT NULL ORDER BY 1,2 NULLS FIRST,3 NULLS FIRST,4",
                        sorted().collect { it.take(4) }]
            case 'full':
                String order = (1..width()).collect { "$it NULLS FIRST" }.join(',')
                return ["SELECT ${projection(spark)} FROM $table ORDER BY $order", sorted()]
            default:
                throw new IllegalArgumentException("Unknown query: $kind")
        }
    }
}
