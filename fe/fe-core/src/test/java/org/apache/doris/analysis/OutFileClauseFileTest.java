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

package org.apache.doris.analysis;

import org.apache.doris.catalog.ArrayType;
import org.apache.doris.catalog.MapType;
import org.apache.doris.catalog.StructField;
import org.apache.doris.catalog.StructType;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;

import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

class OutFileClauseFileTest {
    @Test
    void orcPreservesFieldNamesAtEachLevel() throws Exception {
        OutFileClause clause = new OutFileClause("hdfs://nn/export/fields_", "orc",
                Collections.singletonMap("hadoop.username", "doris"));
        StructType nested = new StructType(new ArrayList<>(Arrays.asList(
                new StructField("unit:price", Type.INT), new StructField("item`code", Type.STRING))));
        clause.analyze(Arrays.asList(new SlotRef(Type.INT, true), new SlotRef(nested, true)),
                Arrays.asList("id", "order, details`"), true);
        Assertions.assertEquals("struct<id:int,`order, details```:struct<`unit:price`:int,`item``code`:string>>",
                clause.toSinkOptions().getOrcSchema());
    }

    @Test
    void orcQuotesExplicitSchemaNames() throws Exception {
        OutFileClause clause = new OutFileClause("hdfs://nn/export/schema_", "orc",
                ImmutableMap.of("hadoop.username", "doris", "schema", "order:total,int"));
        clause.analyze(Collections.singletonList(new SlotRef(Type.INT, true)),
                Collections.singletonList("amount"), true);
        Assertions.assertEquals("struct<`order:total`:int>", clause.toSinkOptions().getOrcSchema());
    }

    @Test
    void orcDecodesOnlyExplicitSchemaIdentifiers() throws Exception {
        OutFileClause explicit = new OutFileClause("hdfs://nn/export/schema_", "orc",
                ImmutableMap.of("hadoop.username", "doris", "schema", "`order:total`,int;`item``code`,int"));
        explicit.analyze(Arrays.asList(new SlotRef(Type.INT, true), new SlotRef(Type.INT, true)),
                Arrays.asList("amount", "code"), true);
        Assertions.assertEquals("struct<`order:total`:int,`item``code`:int>", explicit.toSinkOptions().getOrcSchema());

        OutFileClause generated = new OutFileClause("hdfs://nn/export/fields_", "orc",
                Collections.singletonMap("hadoop.username", "doris"));
        generated.analyze(Collections.singletonList(new SlotRef(Type.INT, true)),
                Collections.singletonList("`order:total`"), true);
        Assertions.assertEquals("struct<```order:total```:int>", generated.toSinkOptions().getOrcSchema());
    }

    @Test
    void orcRejectsEmptyAndMalformedExplicitNames() {
        for (String name : Arrays.asList("", "``", "`unclosed", "`bad`name`", "`closed`extra")) {
            OutFileClause clause = new OutFileClause("hdfs://nn/export/schema_", "orc",
                    ImmutableMap.of("hadoop.username", "doris", "schema", name + ",int"));
            AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                    () -> clause.analyze(Collections.singletonList(new SlotRef(Type.INT, true)),
                            Collections.singletonList("amount"), true), name);
            Assertions.assertEquals("Invalid ORC schema field name", error.getDetailMessage(), name);
        }
    }

    @Test
    void orcPreservesLiteralBackticksInExplicitNames() throws Exception {
        OutFileClause clause = new OutFileClause("hdfs://nn/export/schema_", "orc",
                ImmutableMap.of("hadoop.username", "doris", "schema", "````,int;item`code,int"));
        clause.analyze(Arrays.asList(new SlotRef(Type.INT, true), new SlotRef(Type.INT, true)),
                Arrays.asList("amount", "code"), true);
        Assertions.assertEquals("struct<````:int,`item``code`:int>", clause.toSinkOptions().getOrcSchema());
    }

    @Test
    void orcRejectsTopLevelAndNestedFile() {
        boolean original = Config.enable_outfile_to_local;
        Config.enable_outfile_to_local = true;
        try {
            for (Type type : Arrays.asList(Type.FILE, new ArrayType(Type.FILE),
                    new MapType(Type.STRING, Type.FILE), new StructType(new ArrayList<>(
                            Collections.singletonList(new StructField("asset", Type.FILE)))))) {
                OutFileClause clause = new OutFileClause("file:///tmp/file_", "orc", Collections.emptyMap());
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> clause.analyze(Collections.singletonList(new SlotRef(type, true)),
                                Collections.singletonList("payload"), true));
                Assertions.assertEquals("currently orc do not support column type: FILE", error.getDetailMessage());
            }
        } finally {
            Config.enable_outfile_to_local = original;
        }
    }

    @Test
    void parquetRejectsTopLevelAndNestedFile() {
        boolean original = Config.enable_outfile_to_local;
        Config.enable_outfile_to_local = true;
        try {
            for (Type type : Arrays.asList(Type.FILE, new ArrayType(Type.FILE),
                    new MapType(Type.STRING, Type.FILE), new StructType(new ArrayList<>(
                            Collections.singletonList(new StructField("asset", new ArrayType(Type.FILE))))))) {
                OutFileClause clause = new OutFileClause("file:///tmp/file_", "parquet", Collections.emptyMap());
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> clause.analyze(Collections.singletonList(new SlotRef(type, true)),
                                Collections.singletonList("payload"), true));
                Assertions.assertEquals("Parquet OUTFILE does not support FILE", error.getDetailMessage());
            }
        } finally {
            Config.enable_outfile_to_local = original;
        }
    }

    @Test
    void csvRejectsTopLevelAndNestedFile() {
        boolean original = Config.enable_outfile_to_local;
        Config.enable_outfile_to_local = true;
        try {
            for (Type type : Arrays.asList(Type.FILE, new ArrayType(Type.FILE),
                    new MapType(Type.STRING, Type.FILE))) {
                OutFileClause clause = new OutFileClause("file:///tmp/file_", "csv", Collections.emptyMap());
                AnalysisException error = Assertions.assertThrows(AnalysisException.class,
                        () -> clause.analyze(Collections.singletonList(new SlotRef(type, true)),
                                Collections.singletonList("payload"), true));
                Assertions.assertTrue(error.getDetailMessage().contains("CSV"));
            }
        } finally {
            Config.enable_outfile_to_local = original;
        }
    }

    @Test
    void parquetRetainsOrdinaryNestedTypes() throws Exception {
        boolean original = Config.enable_outfile_to_local;
        Config.enable_outfile_to_local = true;
        try {
            OutFileClause clause = new OutFileClause("file:///tmp/ordinary_", "parquet", Collections.emptyMap());
            clause.analyze(Arrays.asList(new SlotRef(Type.INT, true),
                            new SlotRef(new ArrayType(Type.STRING), true)),
                    Arrays.asList("id", "items"), true);
            Assertions.assertEquals(2, clause.toSinkOptions().getParquetSchemasSize());
        } finally {
            Config.enable_outfile_to_local = original;
        }
    }
}
