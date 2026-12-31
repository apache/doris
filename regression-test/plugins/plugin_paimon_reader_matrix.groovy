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

import com.google.common.io.Closer
import org.apache.doris.regression.action.ProfileAction
import org.apache.doris.regression.suite.Suite
import org.apache.doris.regression.util.NodeType
import org.junit.jupiter.api.Assertions

// Keep the override local to one catalog and remove it before the suite restores SQL settings.
Suite.metaClass.paimonRustReaderPoint = { String catalog ->
    Suite suite = delegate as Suite
    Assertions.assertEquals("true", suite.getFeConfig("enable_debug_points"),
            "The Paimon Rust reader override requires enable_debug_points=true on the FEs")
    String point = "PaimonScan.testRustReader.${catalog}"
    def debug = suite.GetDebugPoint()
    def closer = Closer.create()
    try {
        debug.operateDebugPointForAllFEs { host, port ->
            if (port != -1) {
                // A timed-out request may already have installed the point.
                closer.register({ debug.disableDebugPoint(host, port, NodeType.FE, point, suite.context.config) }
                        as Closeable)
                debug.enableDebugPoint(host, port, NodeType.FE, point, [timeout: 600], suite.context.config)
            }
        }
        return closer
    } catch (Throwable error) {
        try {
            throw closer.rethrow(error)
        } finally {
            closer.close()
        }
    }
}

// Each case supplies an independent oracle. The first query for each fixture can also
// request exact reader sets for default and Rust-enabled scans, including mixed splits.
Suite.metaClass.checkPaimonReaders = { String rustCatalog = null, Closure cases ->
    Suite suite = delegate as Suite
    def profiles = new ProfileAction(suite.context)
    def settings = ["enable_file_scanner_v2", "enable_profile", "force_jni_scanner",
                    "enable_paimon_rust_reader", "enable_push_down_no_group_agg"]
    def saved = settings.collectEntries { [(it): suite.sql("select @@${it}")[0][0]] }
    // EXPLAIN counts native Avro ranges even though only columnar readers can refine splits.
    def nativeMarkers = [parquet: "ParquetReader", orc: "OrcReader", avro: "AvroReader"]
    def markers = nativeMarkers + [jni: "PaimonJniReadBatchCalls", rust: "PaimonRustReader"]
    // Normalize JDBC numeric widths without treating SQL NULL as the string "null".
    def rows = { List result -> result.collect { row -> row.collect { it?.toString() } } }
    try {
        suite.sql "set enable_file_scanner_v2=true"
        suite.sql "set enable_profile=true"
        suite.sql "set enable_push_down_no_group_agg=false"
        def runCases = { boolean force, boolean rust, boolean override ->
            suite.sql "set force_jni_scanner=${force}"
            suite.sql "set enable_paimon_rust_reader=${rust}"
            cases.call { String query, List expected, List normal = null, List enabled = null, List forcedRust = enabled ->
                String label = "force_jni_scanner=${force}, enable_paimon_rust_reader=${rust}, override=${override}, ${query}"
                def actual = suite.sql(query)
                Assertions.assertEquals(rows(expected), rows(actual), label)
                if (normal == null && enabled == null) {
                    return
                }
                List readers = force ? ["jni"] : (override ? forcedRust : (rust ? enabled : normal))
                Assertions.assertTrue(readers && markers.keySet().containsAll(readers), label)
                String queryId = suite.sql("select last_query_id()")[0][0].toString()
                def required = ["Profile Completion State: COMPLETE", "FileScannerV2"]
                required.addAll(readers.collect { markers[it] })
                String profile = profiles.getProfile(queryId, required)
                markers.each { name, marker ->
                    Assertions.assertEquals(readers.contains(name), profile.contains(marker), "${label} / ${marker}")
                }
                String plan = suite.sql("explain " + query).flatten().join("\n")
                def counts = plan =~ /paimonNativeReadSplits=(\d+)\/(\d+)/
                Assertions.assertTrue(counts.find(), label)
                int raw = counts.group(1) as int
                int total = counts.group(2) as int
                Assertions.assertTrue(total > 0 && raw <= total, label)
                Assertions.assertEquals(readers.any { nativeMarkers.containsKey(it) }, raw > 0, label)
                Assertions.assertEquals(readers.contains("jni") || readers.contains("rust"), raw < total, label)
            }
        }
        [[true, false], [false, false], [false, true], [true, true]].each { force, rust ->
            runCases(force, rust, false)
        }
        if (rustCatalog != null) {
            try (def point = suite.paimonRustReaderPoint(rustCatalog)) {
                runCases(false, true, true)
            }
        }
    } finally {
        saved.each { name, value -> suite.sql "set ${name}=${value}" }
    }
}

// HDFS and OSS expose the same compacted fixtures. Keep the oracle independent of the reader.
Suite.metaClass.checkPaimonDeletionVectorFixtures = { ->
    Suite suite = delegate as Suite
    suite.checkPaimonReaders { check ->
        for (String fmt : ["parquet", "orc"]) {
            String table = "deletion_vector_${fmt}"
            check("select id from ${table} where id>2 order by id", [[3],[4]])
            check("select count(*) from ${table}", [[3]])
            check("select count(*),sum(id) from ${table} where id in (3,4)", [[2,7]])
            check("select id from ${table} where id>2 order by id limit 1 offset 1", [[4]])
            check("select count(*) from ${table} where id<=2", [[1]])
        }
    }
}
