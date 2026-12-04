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

// ivf_cluster_rows: IVF indexes without a fixed nlist size every segment's nlist as
// round(rows / ivf_cluster_rows). ivf_nprobe_ratio: probe ceil(ratio * nlist) lists per segment.
suite ("ivf_cluster_rows_test") {
    sql "set enable_ann_index_result_cache = false"

    def ddlOf = { String name, String extraProps ->
        return """
        CREATE TABLE ${name} (
            id INT NOT NULL,
            embedding ARRAY<FLOAT> NOT NULL,
            INDEX idx_emb (`embedding`) USING ANN PROPERTIES(
                    "index_type"="ivf_on_disk",
                    "metric_type"="l2_distance",
                    "dim"="3"${extraProps}
            )
        ) ENGINE=OLAP
        DUPLICATE KEY(id)
        DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
        """
    }
    def createTable = { String name, String extraProps ->
        sql "drop table if exists ${name}"
        sql ddlOf(name, extraProps)
    }

    // Neither nlist nor ivf_cluster_rows: the default is persisted in the index properties.
    createTable("ivf_cluster_rows_default", "")
    def ddl = sql "show create table ivf_cluster_rows_default"
    assertTrue(ddl[0][1].contains('"ivf_cluster_rows" = "384"'), ddl[0][1])
    assertTrue(ddl[0][1].contains('"ivf_max_nlist" = "65536"'), ddl[0][1])

    // Explicit ivf_cluster_rows is kept as given; an explicit nlist adds no ivf_cluster_rows.
    createTable("ivf_cluster_rows_explicit", ''',"ivf_cluster_rows"="2"''')
    ddl = sql "show create table ivf_cluster_rows_explicit"
    assertTrue(ddl[0][1].contains('"ivf_cluster_rows" = "2"'), ddl[0][1])
    assertTrue(ddl[0][1].contains('"ivf_max_nlist" = "65536"'), ddl[0][1])
    createTable("ivf_cluster_rows_fixed", ''',"nlist"="3"''')
    ddl = sql "show create table ivf_cluster_rows_fixed"
    // match the quoted property key: the table name itself contains "ivf_cluster_rows"
    assertFalse(ddl[0][1].contains('"ivf_cluster_rows"'), ddl[0][1])

    // Expected failures must go through the test action's own sql, not the createTable closure.
    sql "drop table if exists ivf_cluster_rows_bad"
    test {
        sql ddlOf("ivf_cluster_rows_bad", ''',"nlist"="3","ivf_cluster_rows"="2"''')
        exception "nlist and ivf_cluster_rows of ann index are mutually exclusive"
    }
    test {
        sql ddlOf("ivf_cluster_rows_bad", ''',"ivf_cluster_rows"="0"''')
        exception "ivf_cluster_rows of ann index must be in [1, 65536]"
    }
    test {
        sql ddlOf("ivf_cluster_rows_bad", ''',"nlist"="3","ivf_max_nlist"="8"''')
        exception "nlist and ivf_max_nlist of ann index are mutually exclusive"
    }
    test {
        sql ddlOf("ivf_cluster_rows_bad", ''',"ivf_max_nlist"="65537"''')
        exception "ivf_max_nlist of ann index must be in [1, 65536]"
    }
    // ivf_max_nlist alone keeps the given cap and adds the default ivf_cluster_rows
    createTable("ivf_cluster_rows_capped", ''',"ivf_max_nlist"="2"''')
    ddl = sql "show create table ivf_cluster_rows_capped"
    assertTrue(ddl[0][1].contains('"ivf_max_nlist" = "2"'), ddl[0][1])
    assertTrue(ddl[0][1].contains('"ivf_cluster_rows" = "384"'), ddl[0][1])
    test {
        sql """
        CREATE TABLE ivf_cluster_rows_bad (
            id INT NOT NULL,
            embedding ARRAY<FLOAT> NOT NULL,
            INDEX idx_emb (`embedding`) USING ANN PROPERTIES(
                    "index_type"="hnsw", "metric_type"="l2_distance", "dim"="3",
                    "ivf_cluster_rows"="2"
            )
        ) ENGINE=OLAP DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1
        PROPERTIES ("replication_num" = "1");
        """
        exception "ivf_cluster_rows is only supported for ivf/ivf_on_disk type"
    }

    // 8 rows with ivf_cluster_rows=2 -> nlist = 4 in the single segment.
    sql """
    INSERT INTO ivf_cluster_rows_explicit VALUES
    (1, [1.0, 2.0, 3.0]), (2, [0.5, 2.1, 2.9]), (3, [10.0, 10.0, 10.0]), (4, [20.0, 20.0, 20.0]),
    (5, [50.0, 20.0, 20.0]), (6, [60.0, 20.0, 20.0]), (7, [11.0, 9.0, 10.5]), (8, [55.0, 21.0, 19.0]);
    """
    def topn = "select id from ivf_cluster_rows_explicit order by l2_distance_approximate(embedding, [1.0,2.0,3.0]) limit 3"

    // New sessions use proportional probing for both fixed-nlist and cluster-rows indexes.
    assertEquals("-1", sql("select @@ivf_nprobe")[0][0].toString())
    assertEquals(0.05, Double.parseDouble(sql("select @@ivf_nprobe_ratio")[0][0].toString()))

    // ivf_nprobe_ratio validation
    test {
        sql "set ivf_nprobe_ratio = 1.5"
        exception "ivf_nprobe_ratio must be in [0, 1]"
    }
    test {
        sql "set ivf_nprobe_ratio = -0.1"
        exception "ivf_nprobe_ratio must be in [0, 1]"
    }

    // ratio 1.0 probes all lists, i.e. exact search over the segment.
    sql "set ivf_nprobe_ratio = 1.0"
    def allLists = sql topn
    assertEquals([[1], [2], [3]], allLists)

    // ratio r behaves like ivf_nprobe = ceil(r * 4); ratio 0 falls back to ivf_nprobe.
    sql "set ivf_nprobe_ratio = 0.5"
    def half = sql topn
    sql "set ivf_nprobe_ratio = 0"
    sql "set ivf_nprobe = 2"
    def absolute = sql topn
    assertEquals(absolute, half)
    sql "set ivf_nprobe = 4"
    assertEquals(allLists, sql(topn))
    sql "set ivf_nprobe = 32"

    sql "drop table if exists ivf_cluster_rows_default"
    sql "drop table if exists ivf_cluster_rows_explicit"
    sql "drop table if exists ivf_cluster_rows_fixed"
    sql "drop table if exists ivf_cluster_rows_capped"
    sql "drop table if exists ivf_cluster_rows_bad"
}
