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

package org.apache.doris.nereids.rules.rewrite;

import org.apache.doris.analysis.ColumnAccessPath;
import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.analysis.SlotDescriptor;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.Pair;
import org.apache.doris.common.Triple;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.rules.RuleType;
import org.apache.doris.nereids.rules.rewrite.AccessPathExpressionCollector.CollectAccessPathResult;
import org.apache.doris.nereids.rules.rewrite.NestedColumnPruning.DataTypeAccessTree;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.ArrayItemReference;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.IsNull;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Coalesce;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalOlapScan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalCTEConsumer;
import org.apache.doris.nereids.trees.plans.physical.PhysicalGenerate;
import org.apache.doris.nereids.trees.plans.physical.PhysicalPlan;
import org.apache.doris.nereids.trees.plans.physical.PhysicalUnion;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.NestedColumnPrunable;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.MemoPatternMatchSupported;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.planner.OlapScanNode;
import org.apache.doris.planner.PlanFragment;
import org.apache.doris.planner.TableFunctionNode;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multimap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.TreeSet;
import java.util.function.Consumer;

public class PruneNestedColumnTest extends TestWithFeService implements MemoPatternMatchSupported {
    @BeforeAll
    public void createTable() throws Exception {
        createDatabase("test");
        useDatabase("test");

        createTable("create table tbl(\n"
                + "  id int,\n"
                + "  value int,\n"
                + "  s struct<\n"
                + "    city: string,\n"
                + "    data: array<map<\n"
                + "      int,\n"
                + "      struct<a: int, b: double>\n"
                + "    >>\n"
                + ">)\n"
                + "properties ('replication_num'='1')");

        createTable("create table tbl2(\n"
                + "  id2 int,\n"
                + "  value int,\n"
                + "  s2 struct<\n"
                + "    city2: string,\n"
                + "    data2: array<map<\n"
                + "      int,\n"
                + "      struct<a2: int, b2: double>\n"
                + "    >>\n"
                + ">)\n"
                + "properties ('replication_num'='1')");

        createTable("create table variant_tbl(\n"
                + "  id int,\n"
                + "  v variant\n"
                + ") properties ('replication_num'='1')");

        createTable("create table two_variant_tbl(\n"
                + "  id int,\n"
                + "  v1 variant,\n"
                + "  v2 variant\n"
                + ") properties ('replication_num'='1')");

        // Table for string-length offset-only optimization tests
        createTable("create table str_tbl(\n"
                + "  id int,\n"
                + "  str_col string,\n"
                + "  c_struct struct<f1: int, f3: string>,\n"
                + "  map_col map<string, string>\n"
                + ") properties ('replication_num'='1')");

        createTable("create table nested_container_tbl(\n"
                + "  id int,\n"
                + "  s struct<\n"
                + "    arr: array<struct<str_field: string, int_field: int>>,\n"
                + "    m: map<string, string>\n"
                + "  >\n"
                + ") properties ('replication_num'='1')");

        createTable("create table nested_array_tbl(\n"
                + "  id int,\n"
                + "  a array<array<int>>,\n"
                + "  indexes array<bigint>\n"
                + ") properties ('replication_num'='1')");

        createTable("create table map_array_tbl(\n"
                + "  id int,\n"
                + "  map_arr_col map<string, array<int>>\n"
                + ") properties ('replication_num'='1')");

        createTable("create table array_map_meta_tbl(\n"
                + "  id int,\n"
                + "  a array<struct<v: int>>\n"
                + ") properties ('replication_num'='1')");

        createTable("create table array_map_map_producer_tbl(\n"
                + "  id int,\n"
                + "  m map<string, struct<v: int>>\n"
                + ") properties ('replication_num'='1')");

        createTable("create table map_array_value_tbl(\n"
                + "  id int,\n"
                + "  s struct<\n"
                + "    m: map<string, array<struct<verified: boolean, value: int>>>\n"
                + "  >\n"
                + ") properties ('replication_num'='1')");

        createTable("create table meta_name_tbl(\n"
                + "  id int,\n"
                + "  s struct<`NULL`: string, `OFFSET`: string>\n"
                + ") properties ('replication_num'='1')");

        // Nested struct for verifying multi-level META NULL path generation.
        // All fields are nullable by default (no NOT NULL in DDL).
        createTable("create table nested_struct_tbl(\n"
                + "  id int,\n"
                + "  s struct<`outer`: struct<`a`: string, `inner_f`: string>>\n"
                + ") properties ('replication_num'='1')");

        // Struct holding a nested struct plus a sibling field. The sibling makes the column
        // prunable, while element_at(wrapper, 'payload') gives the TRY_CAST a derived child that
        // is rebuilt (not just re-typed) when the sibling is pruned away.
        createTable("create table try_cast_nested_tbl(\n"
                + "  id int,\n"
                + "  wrapper struct<\n"
                + "    payload: struct<good: string, bad: string>,\n"
                + "    unused: int\n"
                + "  >\n"
                + ") properties ('replication_num'='1')");

        // Tables for outer-join nullability test: verifying that synthetic nullability
        // from outer join does NOT cause META NULL paths on physically NOT NULL columns.
        createTable("create table driving_tbl(\n"
                + "  id int\n"
                + ") properties ('replication_num'='1')");

        createTable("create table not_null_struct_tbl(\n"
                + "  id int,\n"
                + "  s struct<f: int> not null\n"
                + ") properties ('replication_num'='1')");

        // Table for verifying that NOT NULL struct FIELD is preserved in pruned type
        // when a sibling field is also accessed.
        // Doris DDL does not support NOT NULL on individual struct fields, so the
        // NOT NULL branch is tested via testNotNullFieldPreservedInAccessPaths
        // which constructs the StructType programmatically.
        createTable("create table nullable_struct_tbl_two_fields(\n"
                + "  id int,\n"
                + "  s struct<f: int, g: int>\n"
                + ") properties ('replication_num'='1')");

        // The column name is not all lower case: access paths are collected lower-cased, while the
        // whole-column path keeps the catalog name.
        createTable("create table upper_case_tbl(\n"
                + "  id int,\n"
                + "  S struct<City: string, Zip: int>\n"
                + ") properties ('replication_num'='1')");

        createTable("create table mor_tbl(k varchar(20), k2 int, v string, seq bigint) "
                + "unique key(k, k2) distributed by hash(k) buckets 1 "
                + "properties ('replication_num'='1', 'enable_unique_key_merge_on_write'='false', "
                + "'sequence_mapping.seq'='v')");
        createTable("create table agg_tbl(k varchar(20), k2 int, v varchar(20) max, n int sum, "
                + "s struct<a: string, b: int> replace, arr array<string> replace, txt string replace, "
                + "kept string replace_if_not_null, marker int replace) "
                + "aggregate key(k, k2) distributed by hash(k) buckets 1 "
                + "properties ('replication_num'='1')");
        createTable("create table mow_tbl(k varchar(20), v string, seq bigint) "
                + "unique key(k) distributed by hash(k) buckets 1 "
                + "properties ('replication_num'='1', 'enable_unique_key_merge_on_write'='true', "
                + "'function_column.sequence_col'='seq')");

        createTable("create table unnest_struct_tbl(\n"
                + "  id int,\n"
                + "  a array<struct<v: int, w: int, z: int>>,\n"
                + "  b array<struct<v: int, w: int, z: int>>,\n"
                + "  arr_int array<int>,\n"
                + "  arr_int2 array<int>,\n"
                + "  nested_arr array<array<int>>,\n"
                + "  s struct<f1: int, f2: int, f3: int>,\n"
                + "  n struct<skip: int, payload: struct<discard: int, v: int>>,\n"
                + "  m map<int, struct<v: int, w: int, z: int>>\n"
                + ") properties ('replication_num'='1')");

        connectContext.getSessionVariable().setDisableNereidsRules(RuleType.PRUNE_EMPTY_PARTITION.name());
        connectContext.getSessionVariable().enableNereidsTimeout = false;
    }

    @Test
    public void testMergeOnReadAccessPaths() throws Exception {
        String plan = getSQLPlanOrErrorMsg("explain select length(k), k2 is null, length(v), seq is null "
                + "from mor_tbl order by 1, 2, 3, 4");
        Assertions.assertTrue(plan.contains("v.OFFSET"), plan);
        Assertions.assertFalse(plan.contains("k.OFFSET"), plan);
        Assertions.assertFalse(plan.contains("k2.NULL"), plan);
        Assertions.assertFalse(plan.contains("seq.NULL"), plan);
        assertNoAccessPaths(rewriteAndFindScanSlot("select 1 from mor_tbl where k2 is null", "k2", false));
    }

    @Test
    public void testAggregateKeyAccessPaths() {
        assertNoAccessPaths(rewriteAndFindScanSlot("select length(k) from agg_tbl", "k", false));
        assertNoAccessPaths(rewriteAndFindScanSlot("select k2 is null from agg_tbl", "k2", false));
    }

    @Test
    public void testAggregateValueAccessPaths() {
        assertNoAccessPaths(rewriteAndFindScanSlot("select length(v) from agg_tbl", "v", false));
        assertNoAccessPaths(rewriteAndFindScanSlot("select n is null from agg_tbl", "n", false));
    }

    @Test
    public void testReplaceValueAccessPaths() throws Exception {
        String plan = getSQLPlanOrErrorMsg("explain select cardinality(arr), length(txt), length(kept), "
                + "marker is null from agg_tbl");
        Assertions.assertTrue(plan.contains("arr.OFFSET"), plan);
        Assertions.assertTrue(plan.contains("txt.OFFSET"), plan);
        Assertions.assertTrue(plan.contains("kept.OFFSET"), plan);
        Assertions.assertTrue(plan.contains("marker.NULL"), plan);
        assertColumn("select length(element_at(s, 'a')) from agg_tbl", "struct<a:text>",
                ImmutableList.of(metaPath("s", "a", "OFFSET")), ImmutableList.of());
    }

    @Test
    public void testMappedSequenceAccessPaths() {
        assertNoAccessPaths(rewriteAndFindScanSlot("select seq is null, v from mor_tbl", "seq", false));
        assertNoAccessPaths(rewriteAndFindScanSlot("select seq is null from mow_tbl", "seq", false));
    }

    @Test
    public void testHiddenSequenceAccessPaths() {
        boolean showHidden = connectContext.getSessionVariable().showHiddenColumns();
        try {
            connectContext.getSessionVariable().setShowHiddenColumns(true);
            assertNoAccessPaths(rewriteAndFindScanSlot(
                    "select __DORIS_SEQUENCE_COL__ is null from mow_tbl", "__DORIS_SEQUENCE_COL__", false));
        } finally {
            connectContext.getSessionVariable().setShowHiddenColumns(showHidden);
        }
    }

    @Test
    public void testNonMergeKeyAccessPaths() {
        assertStringColumn("select length(k) from mow_tbl", "k", true, ImmutableList.of(metaPath("k", "OFFSET")));
        SlotReference key = rewriteAndFindScanSlot("select id is null from str_tbl", "id", false);
        Assertions.assertEquals(ImmutableList.of(metaPath("id", "NULL")), key.getAllAccessPaths().get());
    }

    @Test
    public void testCaseInsensitive() throws Exception {
        assertColumn("select element_at(MAP_VALUES(element_at(S, 'DATA')[1])[1], 'B') from tbl",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );
    }

    @Test
    public void testMap() throws Exception {
        assertColumn("select MAP_KEYS(element_at(s, 'data')[0])[1] from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS")),
                ImmutableList.of()
        );

        assertColumn("select MAP_VALUES(element_at(s, 'data')[0])[1] from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES")),
                ImmutableList.of()
        );
    }

    @Test
    public void testMapElementLengthWithMapValuesKeepsKeysPath() throws Exception {
        assertColumn("select length(map_col['a']), map_values(map_col)[1] from str_tbl",
                "map<text,text>",
                ImmutableList.of(
                        path("map_col", "KEYS"),
                        path("map_col", "VALUES"),
                        metaPath("map_col", "VALUES", "OFFSET")),
                ImmutableList.of()
        );
    }

    @Test
    public void testCardinalityArrayElementKeepsOffsetPath() throws Exception {
        assertAllAccessPathsContain(
                "select cardinality(element_at(a, 1)) from nested_array_tbl",
                ImmutableList.of(metaPath("a", "*", "OFFSET")),
                ImmutableList.of(path("a", "*")));
    }

    @Test
    public void testCardinalityArrayMapCollectsContainerOffsetPath() throws Exception {
        // ARRAY_MAP keeps the container shape of its inputs, so cardinality(array_map(...)) must
        // collect the input array's OFFSET metadata. Passing the OFFSET requirement into the lambda
        // body instead yields `a.*.OFFSET`, an OFFSET at the struct element level that the BE
        // rejects; the element data the lambda reads must stay collected as well.
        assertColumn("select cardinality(array_map(x -> x, a)) from array_map_meta_tbl",
                "array<struct<v:int>>",
                ImmutableList.of(path("a", "*"), metaPath("a", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testCardinalityArrayMapOnNestedArrayCollectsContainerOffsetPath() throws Exception {
        assertColumn("select cardinality(array_map(x -> x, element_at(s, 'arr'))) "
                        + "from nested_container_tbl",
                "struct<arr:array<struct<str_field:text,int_field:int>>>",
                ImmutableList.of(
                        path("s", "arr", "*"),
                        metaPath("s", "arr", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testCardinalityArrayMapOnMapValueCollectsValueOffsetPath() throws Exception {
        assertAllAccessPathsContain(
                "select cardinality(array_map(x -> x, element_at(element_at(s, 'm'), 'k'))) "
                        + "from map_array_value_tbl",
                ImmutableList.of(
                        path("s", "m", "KEYS"),
                        path("s", "m", "VALUES", "*"),
                        metaPath("s", "m", "VALUES", "OFFSET")),
                ImmutableList.of(
                        metaPath("s", "m", "VALUES", "*", "OFFSET")));
    }

    @Test
    public void testIsNullArrayMapCollectsContainerNullPath() throws Exception {
        assertAllAccessPathsContain(
                "select array_map(x -> x, a) is null from array_map_meta_tbl",
                ImmutableList.of(metaPath("a", "NULL")),
                ImmutableList.of(metaPath("a", "*", "NULL")));
    }

    @Test
    public void testCardinalityArrayMapKeepsElementFieldTheLambdaReads() throws Exception {
        assertColumn("select cardinality(array_map(x -> x.v + 1, a)) from array_map_meta_tbl",
                "array<struct<v:int>>",
                ImmutableList.of(path("a", "*", "v"), metaPath("a", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testArrayMapResultElementMetadataKeepsLambdaPayloadOnly() throws Exception {
        // cardinality() of a selected ARRAY_MAP element addresses an element of the ARRAY_MAP
        // result, whose shape is produced by the lambda, not the input array container. That
        // metadata cannot be routed to the input array's element: doing so emitted the invalid
        // `a.*.OFFSET` on a struct element, so only the element data the lambda reads is kept.
        assertColumn("select cardinality(element_at(array_map(x -> array(x.v), a), 1)) "
                        + "from array_map_meta_tbl",
                "array<struct<v:int>>",
                ImmutableList.of(path("a", "*", "v")),
                ImmutableList.of());

        assertColumn("select element_at(array_map(x -> array(x.v), a), 1) is null "
                        + "from array_map_meta_tbl",
                "array<struct<v:int>>",
                ImmutableList.of(path("a", "*", "v")),
                ImmutableList.of());
    }

    @Test
    public void testArrayMapOnMapProducerUsesMapContainerMetadata() throws Exception {
        // map_values / map_keys produce an array whose container is the map itself: its length is
        // the map's entry count. The OFFSET requirement must be collected on the map column, as
        // cardinality(map_values(m)) does, instead of the VALUES / KEYS sub-column, which has no
        // offsets of its own when the value is a struct (`m.VALUES.OFFSET` fails in the BE).
        assertColumn("select cardinality(array_map(x -> x.v + 1, map_values(m))) "
                        + "from array_map_map_producer_tbl",
                "map<text,struct<v:int>>",
                ImmutableList.of(path("m", "VALUES", "v"), metaPath("m", "OFFSET")),
                ImmutableList.of());

        assertColumn("select cardinality(array_map(x -> 1, map_keys(m))) "
                        + "from array_map_map_producer_tbl",
                "map<text,struct<v:int>>",
                ImmutableList.of(path("m", "KEYS"), metaPath("m", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testComparatorArraySortKeepsPayloadPath() throws Exception {
        assertColumn("select array_sort((x, y) -> if(cardinality(x) < cardinality(y), -1, "
                        + "if(cardinality(x) = cardinality(y), 0, 1)), a) from nested_array_tbl",
                "array<array<int>>",
                ImmutableList.of(path("a")),
                ImmutableList.of());
    }

    @Test
    public void testElementAtLambdaIndexKeepsPayloadPath() throws Exception {
        assertColumns("select array_map((a, i) -> element_at(a, i), a, indexes) "
                        + "from nested_array_tbl where indexes is not null",
                ImmutableList.of(
                        Triple.of(
                                "array<array<int>>",
                                ImmutableList.of(path("a", "*", "*")),
                                ImmutableList.of()),
                        Triple.of(
                                "array<bigint>",
                                ImmutableList.of(path("indexes", "*"), metaPath("indexes", "NULL")),
                                ImmutableList.of(metaPath("indexes", "NULL")))
                ));
    }

    @Test
    public void testCardinalityMapElementKeepsValueOffsetPath() throws Exception {
        assertColumn("select cardinality(map_arr_col['a']) from map_array_tbl",
                "map<text,array<int>>",
                ImmutableList.of(path("map_arr_col", "KEYS"), metaPath("map_arr_col", "VALUES", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testTransformValuesPreservesValueOffsetMetaPath() throws Exception {
        assertAllAccessPathsContain(
                "select transform_values((k, v) -> size(v), map_arr_col) from map_array_tbl",
                ImmutableList.of(
                        path("map_arr_col", "KEYS"),
                        metaPath("map_arr_col", "VALUES", "OFFSET")),
                ImmutableList.of(path("map_arr_col", "VALUES", "OFFSET")));
    }

    @Test
    public void testTransformValuesPreservesValueNullMetaPath() throws Exception {
        assertAllAccessPathsContain(
                "select transform_values((k, v) -> v is null, element_at(s, 'data')[1]) from tbl",
                ImmutableList.of(
                        path("s", "data", "*", "KEYS"),
                        metaPath("s", "data", "*", "VALUES", "NULL")),
                ImmutableList.of(path("s", "data", "*", "VALUES", "NULL")));
    }

    @Test
    public void testFullFieldAccessKeepsExactMetadataPath() throws Exception {
        assertColumn("select element_at(s, 'city') from tbl "
                        + "where element_at(s, 'city') is null",
                "struct<city:text>",
                ImmutableList.of(path("s", "city"), metaPath("s", "city", "NULL")),
                ImmutableList.of(metaPath("s", "city", "NULL")));

        assertColumn("select cardinality(element_at(s, 'data')), element_at(s, 'data') from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data"), metaPath("s", "data", "OFFSET")),
                ImmutableList.of());

        assertColumn("select cardinality(a), a from nested_array_tbl",
                "array<array<int>>",
                ImmutableList.of(path("a")),
                ImmutableList.of());

        assertColumn("select cardinality(map_arr_col['a']), map_arr_col['a'] from map_array_tbl",
                "map<text,array<int>>",
                ImmutableList.of(
                        path("map_arr_col", "KEYS"),
                        path("map_arr_col", "VALUES"),
                        metaPath("map_arr_col", "VALUES", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testWholeUpperCaseColumnOutputKeepsSubFieldPredicatePath() throws Exception {
        // [S] (catalog name) must cover the lower-cased predicate path [s, city]; otherwise
        // [s, city] is appended to the all access paths next to the whole column.
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(
                "select S from upper_case_tbl where struct_element(S, 'City') = 'x'");
        TreeSet<ColumnAccessPath> allAccessPaths = new TreeSet<>();
        TreeSet<ColumnAccessPath> predicateAccessPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            allAccessPaths.addAll(slotDescriptor.getAllAccessPaths());
            predicateAccessPaths.addAll(slotDescriptor.getPredicateAccessPaths());
        }
        Assertions.assertEquals(ImmutableList.of(path("S")), ImmutableList.copyOf(allAccessPaths));
        Assertions.assertEquals(ImmutableList.of(path("s", "city")), ImmutableList.copyOf(predicateAccessPaths));
    }

    @Test
    public void testCardinalityMapElementOffsetPredicateStaysOutOfAllAccessPaths() throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(
                "select element_at(element_at(element_at(element_at(s, 'm'), 'null'), 1), 'verified') "
                        + "from map_array_value_tbl "
                        + "where cardinality(element_at(element_at(s, 'm'), 'null')) > 0");
        TreeSet<ColumnAccessPath> allAccessPaths = new TreeSet<>();
        TreeSet<ColumnAccessPath> predicateAccessPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            allAccessPaths.addAll(slotDescriptor.getAllAccessPaths());
            predicateAccessPaths.addAll(slotDescriptor.getPredicateAccessPaths());
        }
        Assertions.assertFalse(allAccessPaths.contains(metaPath("s", "m", "*", "OFFSET")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(allAccessPaths.contains(path("s", "m", "KEYS")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(allAccessPaths.contains(path("s", "m", "VALUES", "*", "verified")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(allAccessPaths.contains(metaPath("s", "m", "VALUES", "OFFSET")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(predicateAccessPaths.contains(path("s", "m", "KEYS")),
                "predicateAccessPaths=" + predicateAccessPaths);
        Assertions.assertTrue(predicateAccessPaths.contains(metaPath("s", "m", "VALUES", "OFFSET")),
                "predicateAccessPaths=" + predicateAccessPaths);
    }

    @Test
    public void testMapElementArrayNullPredicateStaysOutOfAllAccessPaths() throws Exception {
        // The map-star NULL path expands to precise KEYS/VALUES paths instead of broad s.m.*.
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(
                "select element_at(element_at(element_at(element_at(s, 'm'), 'null'), 1), 'verified') "
                        + "from map_array_value_tbl "
                        + "where element_at(element_at(s, 'm'), 'null') is null");
        TreeSet<ColumnAccessPath> allAccessPaths = new TreeSet<>();
        TreeSet<ColumnAccessPath> predicateAccessPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            allAccessPaths.addAll(slotDescriptor.getAllAccessPaths());
            predicateAccessPaths.addAll(slotDescriptor.getPredicateAccessPaths());
        }
        Assertions.assertFalse(allAccessPaths.contains(metaPath("s", "m", "*", "NULL")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(allAccessPaths.contains(path("s", "m", "KEYS")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(allAccessPaths.contains(path("s", "m", "VALUES", "*", "verified")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(allAccessPaths.contains(metaPath("s", "m", "VALUES", "NULL")),
                "allAccessPaths=" + allAccessPaths);
        Assertions.assertTrue(predicateAccessPaths.contains(path("s", "m", "KEYS")),
                "predicateAccessPaths=" + predicateAccessPaths);
        Assertions.assertTrue(predicateAccessPaths.contains(metaPath("s", "m", "VALUES", "NULL")),
                "predicateAccessPaths=" + predicateAccessPaths);
    }

    @Test
    public void testVariantAccessPath() throws Exception {
        assertColumn("select v['a']['B'] from variant_tbl",
                "variant",
                ImmutableList.of(path("v", "a", "B")),
                ImmutableList.of()
        );
    }

    @Test
    public void testVariantNumericSegmentsKeepLegacyPath() throws Exception {
        withVariantSubPathPruningDisabled(() -> {
            assertColumn("select v['0']['city'] from variant_tbl",
                    "variant",
                    ImmutableList.of(path("v", "0", "city")),
                    ImmutableList.of());
            assertColumn("select v[0]['city'] from variant_tbl",
                    "variant",
                    ImmutableList.of(path("v", "0", "city")),
                    ImmutableList.of());
            assertColumn("select v['0'], v[0] from variant_tbl",
                    "variant",
                    ImmutableList.of(path("v", "0")),
                    ImmutableList.of());
        });
    }

    @Test
    public void testVariantMultipleObjectAccessPaths() throws Exception {
        withVariantSubPathPruningDisabled(() -> {
            assertColumn("select v['profile']['city'], v['profile']['age'] from variant_tbl",
                    "variant",
                    ImmutableList.of(
                            path("v", "profile", "age"),
                            path("v", "profile", "city")),
                    ImmutableList.of());

            assertColumn("select v['a.b'], v['a']['b'] from variant_tbl",
                    "variant",
                    ImmutableList.of(
                            path("v", "a", "b"),
                            path("v", "a.b")),
                    ImmutableList.of());
        });
    }

    @Test
    public void testVariantMultiProjectionAccessPaths() throws Exception {
        assertVariantSubColumnSlots("select v['a'], v['b']['c'] from variant_tbl",
                ImmutableList.of(
                        ImmutableList.of("a"),
                        ImmutableList.of("b", "c")
                ));
    }

    @Test
    public void testVariantIntegerIndexStopsSubColumnPath() throws Exception {
        // DORIS-28435: an integer index selects an array element, so only the object-key prefix becomes a storage
        // sub-column; a sub-column items.1 would look up a missing object key and return NULL.
        assertVariantSubColumnSlots("select element_at(element_at(v, 'items'), 1), v['items'][-1] from variant_tbl",
                ImmutableList.of(ImmutableList.of("items")));
    }

    @Test
    public void testVariantIntegerIndexPredicateStopsSubColumnPath() throws Exception {
        // Filters stop at the integer index too, also when a string key follows it; the object-key sub-column
        // items.1, spelled like the index, stays a separate slot.
        assertVariantSubColumnSlots("select id from variant_tbl"
                        + " where v['items'][1] = 2 and v['items'][-1]['k'] = 1 and v['items']['1'] = 'x'",
                ImmutableList.of(ImmutableList.of("items"), ImmutableList.of("items", "1")));
    }

    @Test
    public void testVariantPredicateAccessPath() throws Exception {
        assertColumn("select 1 from variant_tbl where v['k'] is not null",
                "variant",
                ImmutableList.of(path("v", "k")),
                ImmutableList.of(path("v", "k"))
        );
    }

    @Test
    public void testVariantRootNullCheckFallsBackToData() {
        SlotReference slot = rewriteAndFindScanSlot(
                "select 1 from variant_tbl where v is null", "v", false);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(path("v"))),
                new TreeSet<>(slot.getAllAccessPaths().get()));
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(path("v"))),
                new TreeSet<>(slot.getPredicateAccessPaths().get()));
    }

    @Test
    public void testVariantProjectAndPredicateAccessPaths() throws Exception {
        assertVariantSubColumnSlots("select v['a'] from variant_tbl where v['b']['c'] = 1",
                ImmutableList.of(
                        ImmutableList.of("a"),
                        ImmutableList.of("b", "c")
                ));
    }

    @Test
    public void testVariantAliasAccessPathPropagation() throws Exception {
        assertColumn("select x['b'] from (select v['a'] as x from variant_tbl) t",
                "variant",
                ImmutableList.of(path("v", "a", "b")),
                ImmutableList.of()
        );
    }

    @Test
    public void testVariantCteAccessPathPropagation() throws Exception {
        assertColumn("with t as (select id, v from variant_tbl) select t.v['k'] from t",
                "variant",
                ImmutableList.of(path("v", "k")),
                ImmutableList.of()
        );
    }

    @Test
    public void testVariantJoinAccessPathPropagation() throws Exception {
        assertVariantSubColumnSlotCount(
                "select 1 from variant_tbl t1 join variant_tbl t2 on t1.id=t2.id "
                        + "where t1.v['k'] is not null and t2.v['k'] is not null",
                ImmutableList.of("k"),
                2
        );
    }

    @Test
    public void testExplodeVariantAccessPath() throws Exception {
        assertColumn("select x['k'] from variant_tbl lateral view explode(v) tmp as x",
                "variant",
                ImmutableList.of(path("v")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeVariantProjectAndFilterAccessPath() throws Exception {
        assertColumn("select x['x'] from variant_tbl lateral view explode(v['arr']) tmp as x where x['y'] is not null",
                "variant",
                ImmutableList.of(path("v", "arr")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeVariantMultiLevelFieldAccessPath() throws Exception {
        assertColumn("select x['a']['b'] from variant_tbl lateral view explode(v['arr']) tmp as x",
                "variant",
                ImmutableList.of(path("v", "arr")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplodeVariantWithOuterPredicateAccessPath() throws Exception {
        assertAllAccessPathsContain("select x['x'] from variant_tbl lateral view explode(v['arr']) tmp as x "
                        + "where v['filter']['k'] = 1 and x['y'] is not null",
                ImmutableList.of(
                        path("v", "arr"),
                        path("v", "filter", "k")),
                ImmutableList.of());
    }

    @Test
    public void testExplodeVariantAliasPropagationAccessPath() throws Exception {
        assertColumn("select x['m'] from (select v as a from variant_tbl) t lateral view explode(a['arr']) tmp as x "
                        + "where x['n'] is not null",
                "variant",
                ImmutableList.of(path("v", "arr")),
                ImmutableList.of()
        );
    }

    @Test
    public void testMultiArgumentExplodePreservesVariantContainers() throws Exception {
        assertColumn("select x1['k'] from variant_tbl lateral view explode(v, v) tmp as x1, x2",
                "variant",
                ImmutableList.of(path("v")),
                ImmutableList.of());

        assertColumns("select x1['k'] from variant_tbl "
                        + "lateral view explode(v['a'], v['b']) tmp as x1, x2",
                ImmutableList.of(
                        Triple.of("variant", ImmutableList.of(path("v", "a")), ImmutableList.of()),
                        Triple.of("variant", ImmutableList.of(path("v", "b")), ImmutableList.of())));

        assertColumn("select x1['k'] from variant_tbl "
                        + "lateral view explode_outer(v, v) tmp as x1, x2",
                "variant",
                ImmutableList.of(path("v")),
                ImmutableList.of());
    }

    @Test
    public void testMultiArgumentExplodeKeepsUnreadVariantArgumentContainer() throws Exception {
        // x2 is never read, but v2 still decides how many rows explode generates, so the narrow
        // v2['k'] projection must not leave v2 as a partial read. Sub-path pruning, which gives
        // v2['k'] its own slot, only rewrites OLAP scans; with it off, v2['k'] and the explode
        // argument share one slot as they do in an external file scan.
        withVariantSubPathPruningDisabled(() -> {
            assertColumns("select x1['k'], v2['k'] from two_variant_tbl "
                            + "lateral view explode(v1, v2) tmp as x1, x2",
                    ImmutableList.of(
                            Triple.of("variant", ImmutableList.of(path("v1")), ImmutableList.of()),
                            Triple.of("variant", ImmutableList.of(path("v2")), ImmutableList.of())));

            assertColumns("select x2['k'], v1['k'] from two_variant_tbl "
                            + "lateral view explode_outer(v1, v2) tmp as x1, x2",
                    ImmutableList.of(
                            Triple.of("variant", ImmutableList.of(path("v1")), ImmutableList.of()),
                            Triple.of("variant", ImmutableList.of(path("v2")), ImmutableList.of())));
        });
    }

    @Test
    public void testStruct() throws Throwable {
        assertColumn("select element_at(s, 1) from tbl",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );

        assertColumn("select element_at(map_values(element_at(s, 'data')[0])[0], 1) from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );
    }

    @Test
    public void testPruneCast() throws Exception {
        // the map type is changed, so we can not prune type
        assertColumn("select element_at(cast(s as struct<k:text,l:array<map<int,struct<x:int,y:int>>>>), 'k') from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );

        assertColumn("select element_at(cast(s as struct<k:text,l:array<map<int,struct<x:int,y:double>>>>), 'k') from tbl",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );

        assertColumn("select element_at(map_values(element_at(cast(s as struct<k:text,l:array<map<int,struct<x:int,y:double>>>>), 'l')[0])[0], 'x') from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );

        assertColumn("select length(element_at(cast(c_struct as struct<k:int,v:string>), 'v')) from str_tbl",
                "struct<f3:text>",
                ImmutableList.of(metaPath("c_struct", "f3", "OFFSET")),
                ImmutableList.of()
        );

        assertColumn("select length(element_at(cast(c_struct as struct<k:string,v:string>), 'k')) from str_tbl",
                "struct<f1:int,f3:text>",
                ImmutableList.of(path("c_struct")),
                ImmutableList.of()
        );

        assertColumn("select 1 from str_tbl "
                        + "where element_at(cast(c_struct as struct<k:int,v:int>), 'v') is null",
                "struct<f1:int,f3:text>",
                ImmutableList.of(path("c_struct")),
                ImmutableList.of(path("c_struct"))
        );

        assertColumns("select element_at(s, 'city') from (select * from tbl union all select * from tbl2)t",
                ImmutableList.of(
                        Triple.of(
                                "struct<city2:text>",
                                ImmutableList.of(path("s2", "city2")),
                                ImmutableList.of()
                        ),
                        Triple.of(
                                "struct<city:text>",
                                ImmutableList.of(path("s", "city")),
                                ImmutableList.of()
                        )
                )
        );

        assertColumns("select element_at(s, 'city'), element_at(map_values(element_at(s, 'data')[0])[0], 'b') from (select * from tbl union all select * from tbl2)t",
                ImmutableList.of(
                        Triple.of(
                                "struct<city2:text,data2:array<map<int,struct<b2:double>>>>",
                                ImmutableList.of(path("s2", "city2"), path("s2", "data2", "*", "VALUES", "b2")),
                                ImmutableList.of()
                        ),
                        Triple.of(
                                "struct<city:text,data:array<map<int,struct<b:double>>>>",
                                ImmutableList.of(path("s", "city"), path("s", "data", "*", "VALUES", "b")),
                                ImmutableList.of()
                        )
                )
        );
    }

    @Test
    public void testTryCastNotPrunedThroughFieldAccess() throws Exception {
        // TRY_CAST of a composite type keeps whole-value semantics: the conversion fails
        // (and TRY_CAST returns NULL) if ANY field conversion fails. An outer field access
        // element_at(try_cast(s as struct<k:int,...>), 'k') must therefore not narrow the
        // underlying read to the accessed field only — the whole struct is read and the
        // cast target/identity are unchanged.
        assertColumn(
                "select element_at(try_cast(s as struct<k:int,l:array<map<int,struct<a:int,b:double>>>>), 'k')"
                        + " from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of());
    }

    @Test
    public void testTryCastKeptWhenDerivedChildIsRebuilt() throws Exception {
        // Unlike testTryCastNotPrunedThroughFieldAccess, the TRY_CAST child here is not the slot
        // itself but a derived element_at. The whole-value context opened by visitTryCast records
        // [wrapper, payload], which only pins the payload value: the sibling field wrapper.unused
        // is still pruned away, the wrapper slot type changes, and SlotTypeReplacer therefore
        // rebuilds the inner element_at. Rebuilding the cast over that changed child must not
        // downgrade the whole-value TRY_CAST into a strict CAST.
        String sql = "select element_at(try_cast(element_at(wrapper, 'payload') as struct<good:int,bad:int>),"
                + " 'good') from try_cast_nested_tbl";
        assertColumn(sql,
                "struct<payload:struct<good:text,bad:text>>",
                ImmutableList.of(path("wrapper", "payload")),
                ImmutableList.of());
        assertTryCastPreserved(sql, "STRUCT<good:INT,bad:INT>");
    }

    @Test
    public void testPruneArrayLambda() throws Exception {
        // map_values(element_at(s, 'data').*)[0].a
        assertColumn("select element_at(array_map(x -> map_values(x)[0], element_at(s, 'data'))[0], 'a') from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );

        assertColumn("select array_map((x, y) -> element_at(map_values(x)[0], 'a') + element_at(map_values(y)[0], 'b'), element_at(s, 'data'), element_at(s, 'data')) from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a"), path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );

        assertColumn("select array_map(m -> array_map(x -> element_at(map_values(m)[0], 'a'), [1]), "
                        + "element_at(s, 'data')) from tbl",
                        "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );

        assertColumn("select array_map(m -> array_map(x -> element_at(map_values(m)[0], 'a'), [1]), "
                        + "element_at(s, 'data')) from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );
    }

    @Test
    public void testPruneMapEntryLambda() throws Exception {
        assertColumn("select map_exists((k, v) -> element_at(v, 'a') > 0, "
                        + "element_at(s, 'data')[1]) from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );

        assertColumn("select map_all((k, v) -> k > 0, element_at(s, 'data')[1]) from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS")),
                ImmutableList.of()
        );
    }

    @Test
    public void testProject() throws Exception {
        assertColumn("select 100 from tbl", null, null, null);
        assertColumn("select * from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );
        assertColumn("select tbl.* from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );
        assertColumn("select test.tbl.* from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );
        assertColumn("select internal.test.tbl.* from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );
        assertColumn("select s from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );
        assertColumn("select element_at(s, 'city'), s from tbl",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of()
        );
        assertColumn("select element_at(s, 'city') from tbl",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );
        assertColumn("select element_at(s, 'data') from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data")),
                ImmutableList.of()
        );
        assertColumn("select element_at(s, 'data')[1] from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*")),
                ImmutableList.of()
        );
        assertColumn("select map_keys(element_at(s, 'data')[1]) from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS")),
                ImmutableList.of()
        );
        assertColumn("select map_values(element_at(s, 'data')[1]) from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES")),
                ImmutableList.of()
        );
        assertColumn("select element_at(map_values(element_at(s, 'data')[1])[1], 'a') from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );
        assertColumn("select element_at(s, 'data')[1][1] from tbl",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "*")),
                ImmutableList.of()
        );
        assertColumn("select element_at(element_at(s, 'data')[1][1], 'a') from tbl",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "*", "a")),
                ImmutableList.of()
        );
        assertColumn("select element_at(element_at(s, 'data')[1][1], 'b') from tbl",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "*", "b")),
                ImmutableList.of()
        );

        createTable(
                "CREATE TABLE `view_baseall_drop_nereids` (\n"
                        + "            `k1` int(11) NULL,\n"
                        + "            `k3` array<int> NULL\n"
                        + "        ) ENGINE=OLAP\n"
                        + "        DUPLICATE KEY(`k1`)\n"
                        + "        COMMENT 'OLAP'\n"
                        + "        DISTRIBUTED BY HASH(`k1`) BUCKETS 5\n"
                        + "        PROPERTIES (\n"
                        + "        \"replication_allocation\" = \"tag.location.default: 1\",\n"
                        + "        \"is_being_synced\" = \"false\",\n"
                        + "        \"storage_format\" = \"V2\",\n"
                        + "        \"light_schema_change\" = \"true\",\n"
                        + "        \"disable_auto_compaction\" = \"false\"\n"
                        + "        )"
        );
        createView("create view IF NOT EXISTS test_view7_drop_nereids (k1,k2,k3,k4) as\n"
                + "            select *, array_filter(x->x>0,k3),array_filter(`k3`, array_map(x -> x > 0, `k3`)) from view_baseall_drop_nereids order by k1");
        assertColumn("select * from test_view7_drop_nereids order by k1",
                "array<int>",
                ImmutableList.of(path("k3")),
                ImmutableList.of()
        );
    }

    @Test
    public void testFilter() throws Throwable {
        assertColumn("select 100 from tbl where s is not null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "NULL")),
                ImmutableList.of(metaPath("s", "NULL"))
        );

        // The IF expression contributes a parent metadata path, while the struct_element
        // predicate keeps its independent data path.
        assertColumn("select 100 from tbl where if(id = 1, null, s) is not null or element_at(s, 'city') = 'beijing'",
                "struct<city:text>",
                ImmutableList.of(metaPath("s", "NULL"), path("s", "city")),
                ImmutableList.of(metaPath("s", "NULL"), path("s", "city"))
        );

        assertColumn("select 100 from tbl where element_at(s, 'city') is not null",
                "struct<city:text>",
                ImmutableList.of(metaPath("s", "city", "NULL")),
                ImmutableList.of(metaPath("s", "city", "NULL"))
        );

        assertColumn("select 100 from tbl where element_at(s, 'data') is not null",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "data", "NULL")),
                ImmutableList.of(metaPath("s", "data", "NULL"))
        );
        assertColumn("select 100 from tbl where element_at(s, 'data')[1] is not null",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "data", "*", "NULL")),
                ImmutableList.of(metaPath("s", "data", "*", "NULL"))
        );
        assertColumn("select 100 from tbl where map_keys(element_at(s, 'data')[1]) is not null",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "data", "*", "NULL")),
                ImmutableList.of(metaPath("s", "data", "*", "NULL"))
        );
        assertColumn("select 100 from tbl where map_values(element_at(s, 'data')[1]) is not null",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "data", "*", "NULL")),
                ImmutableList.of(metaPath("s", "data", "*", "NULL"))
        );
        assertColumn("select 100 from tbl where element_at(map_values(element_at(s, 'data')[1])[1], 'a') is not null",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(metaPath("s", "data", "*", "VALUES", "a", "NULL")),
                ImmutableList.of(metaPath("s", "data", "*", "VALUES", "a", "NULL"))
        );
        assertColumn("select 100 from tbl where element_at(s, 'data')[1][1] is not null",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS"), metaPath("s", "data", "*", "VALUES", "NULL")),
                ImmutableList.of(path("s", "data", "*", "KEYS"), metaPath("s", "data", "*", "VALUES", "NULL"))
        );
        assertColumn("select 100 from tbl where element_at(element_at(s, 'data')[1][1], 'a') is not null",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS"),
                        metaPath("s", "data", "*", "VALUES", "a", "NULL")),
                ImmutableList.of(path("s", "data", "*", "KEYS"),
                        metaPath("s", "data", "*", "VALUES", "a", "NULL"))
        );
        assertColumn("select 100 from tbl where element_at(element_at(s, 'data')[1][1], 'b') is not null",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS"),
                        metaPath("s", "data", "*", "VALUES", "b", "NULL")),
                ImmutableList.of(path("s", "data", "*", "KEYS"),
                        metaPath("s", "data", "*", "VALUES", "b", "NULL"))
        );
    }

    @Test
    public void testMapKeysAndValuesFunctionNullCheckUseParentMapNullPath() throws Exception {
        // map_keys/map_values are PropagateNullable functions: the returned array is NULL only
        // when the input map is NULL. Their function-level IS NULL predicates must therefore
        // read the parent map null map, not the KEYS/VALUES child null maps.
        assertColumn("select 100 from str_tbl where map_keys(map_col) is null",
                "map<text,text>",
                ImmutableList.of(metaPath("map_col", "NULL")),
                ImmutableList.of(metaPath("map_col", "NULL"))
        );
        assertColumn("select 100 from str_tbl where map_values(map_col) is null",
                "map<text,text>",
                ImmutableList.of(metaPath("map_col", "NULL")),
                ImmutableList.of(metaPath("map_col", "NULL"))
        );

        assertColumn("select map_keys(map_col) from str_tbl where map_keys(map_col) is null",
                "map<text,text>",
                ImmutableList.of(path("map_col", "KEYS"), metaPath("map_col", "NULL")),
                ImmutableList.of(metaPath("map_col", "NULL"))
        );
        assertColumn("select map_values(map_col) from str_tbl where map_values(map_col) is null",
                "map<text,text>",
                ImmutableList.of(path("map_col", "VALUES"), metaPath("map_col", "NULL")),
                ImmutableList.of(metaPath("map_col", "NULL"))
        );
    }

    @Test
    public void testProjectFilter() throws Throwable {
        assertColumn("select element_at(s, 'data') from tbl where element_at(s, 'city') is not null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(
                        path("s", "data"),
                        metaPath("s", "city", "NULL")),
                ImmutableList.of(metaPath("s", "city", "NULL"))
        );

        assertColumn("select element_at(s, 'data') from tbl where element_at(s, 'city') is not null and element_at(s, 'data') is not null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(
                        path("s", "data"),
                        metaPath("s", "city", "NULL"),
                        metaPath("s", "data", "NULL")),
                ImmutableList.of(metaPath("s", "city", "NULL"), metaPath("s", "data", "NULL"))
        );
    }

    @Test
    public void testCte() throws Throwable {
        assertColumn("with t as (select id, s from tbl) select element_at(t1.s, 'city') from t t1 join t t2 on t1.id = t2.id",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );

        assertColumn("with t as (select id, element_at(s, 'city') as c from tbl) select t1.c from t t1 join t t2 on t1.id = t2.id",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );
    }

    @Test
    public void testExplode() throws Exception {
        assertColumn("select 100 from tbl lateral view explode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data")),
                ImmutableList.of()
        );

        assertColumn("select item from tbl lateral view explode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*")),
                ImmutableList.of()
        );

        assertColumn("select map_values(item)[1].a from tbl lateral view explode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );

        assertColumn("select map_values(item)[1].b from tbl lateral view explode(s.data) t as item",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );

        assertColumn("select map_keys(item) from tbl lateral view explode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS")),
                ImmutableList.of()
        );

        assertColumn("select map_keys(item), map_values(item)[1].b from tbl lateral view explode(s.data) t as item",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS"), path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );

        assertColumn("select map_values(item1)[1].b, map_values(item2)[1].a from tbl lateral view explode(s.data, s.data) t as item1, item2",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a"), path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );
    }

    @Test
    public void testJoinUnnestPreservesPredicatesWhenElementPruned() throws Exception {
        String childPredicateSql = "select x.v from unnest_struct_tbl join unnest(a) u(x) on id = 2";
        assertColumn(childPredicateSql,
                "array<struct<v:int>>",
                ImmutableList.of(path("a", "*", "v")),
                ImmutableList.of());
        PhysicalGenerate<?> childPredicateGenerate = assertGenerateConjunctsPreserved(childPredicateSql, 1);
        Assertions.assertTrue(
                childPredicateGenerate.getConjuncts().get(0).getInputSlots().stream()
                        .anyMatch(slot -> slot.getName().equalsIgnoreCase("id")),
                "conjuncts=" + childPredicateGenerate.getConjuncts());

        String projectedGeneratedFieldSql = "select x.v from unnest_struct_tbl join unnest(a) u(x) on x.v = 8";
        assertColumn(projectedGeneratedFieldSql,
                "array<struct<v:int>>",
                ImmutableList.of(path("a", "*", "v")),
                ImmutableList.of());
        PhysicalGenerate<?> projectedFieldGenerate = assertGenerateConjunctsPreserved(projectedGeneratedFieldSql, 1);
        Assertions.assertEquals("STRUCT<v:INT>",
                projectedFieldGenerate.getConjuncts().get(0).getInputSlots().iterator().next().getDataType().toSql());
    }

    @Test
    public void testJoinUnnestCollectsPredicateOnlyGeneratedFields() throws Exception {
        String predicateOnlyFieldSql = "select x.v from unnest_struct_tbl join unnest(a) u(x) on x.w = 2";
        assertColumn(predicateOnlyFieldSql,
                "array<struct<v:int,w:int>>",
                ImmutableList.of(path("a", "*", "v"), path("a", "*", "w")),
                ImmutableList.of());
        PhysicalGenerate<?> predicateOnlyGenerate = assertGenerateConjunctsPreserved(predicateOnlyFieldSql, 1);
        Assertions.assertEquals("STRUCT<v:INT,w:INT>",
                predicateOnlyGenerate.getConjuncts().get(0).getInputSlots().iterator().next().getDataType().toSql());

        String leftJoinUnnestSql = "select x.v from unnest_struct_tbl left join unnest(a) u(x) on x.w = 2";
        assertColumn(leftJoinUnnestSql,
                "array<struct<v:int,w:int>>",
                ImmutableList.of(path("a", "*", "v"), path("a", "*", "w")),
                ImmutableList.of());
        PhysicalGenerate<?> leftJoinGenerate = assertGenerateConjunctsPreserved(leftJoinUnnestSql, 1);
        Assertions.assertEquals("STRUCT<v:INT,w:INT>",
                leftJoinGenerate.getConjuncts().get(0).getInputSlots().iterator().next().getDataType().toSql());

        String dropLeadingFieldInnerSql = "select id, x.w from unnest_struct_tbl join unnest(a) u(x) on x.z = 2";
        assertColumn(dropLeadingFieldInnerSql,
                "array<struct<w:int,z:int>>",
                ImmutableList.of(path("a", "*", "w"), path("a", "*", "z")),
                ImmutableList.of());
        PhysicalGenerate<?> dropLeadingInnerGenerate = assertGenerateConjunctsPreserved(dropLeadingFieldInnerSql, 1);
        Assertions.assertEquals("STRUCT<w:INT,z:INT>",
                dropLeadingInnerGenerate.getConjuncts().get(0).getInputSlots().iterator().next()
                        .getDataType().toSql());

        String dropLeadingFieldLeftSql = "select id, x.w from unnest_struct_tbl left join unnest(a) u(x) on x.z = 2";
        assertColumn(dropLeadingFieldLeftSql,
                "array<struct<w:int,z:int>>",
                ImmutableList.of(path("a", "*", "w"), path("a", "*", "z")),
                ImmutableList.of());
        PhysicalGenerate<?> dropLeadingLeftGenerate = assertGenerateConjunctsPreserved(dropLeadingFieldLeftSql, 1);
        Assertions.assertEquals("STRUCT<w:INT,z:INT>",
                dropLeadingLeftGenerate.getConjuncts().get(0).getInputSlots().iterator().next()
                        .getDataType().toSql());

        String mapUnnestSql = "select v.v from unnest_struct_tbl join unnest(m) u(k, v) on k = 1 and v.w = 2";
        assertColumn(mapUnnestSql,
                "map<int,struct<v:int,w:int>>",
                ImmutableList.of(path("m", "KEYS"), path("m", "VALUES", "v"), path("m", "VALUES", "w")),
                ImmutableList.of());
        assertGenerateConjunctsPreserved(mapUnnestSql, 2);
    }

    @Test
    public void testJoinUnnestRewritesChildNestedSlotInConjunct() throws Exception {
        String childStructPredicateOnlySql =
                "select s.f1, x from unnest_struct_tbl join unnest(arr_int) u(x) on s.f2 = 2";
        assertColumns(childStructPredicateOnlySql,
                ImmutableList.of(
                        Triple.of("array<int>", ImmutableList.of(path("arr_int", "*")), ImmutableList.of()),
                        Triple.of("struct<f1:int,f2:int>",
                                ImmutableList.of(path("s", "f1"), path("s", "f2")),
                                ImmutableList.of())));
        PhysicalGenerate<?> childStructGenerate = assertGenerateConjunctsPreserved(childStructPredicateOnlySql, 1);
        Assertions.assertEquals("STRUCT<f1:INT,f2:INT>",
                childStructGenerate.getConjuncts().get(0).getInputSlots().iterator().next().getDataType().toSql());
    }

    @Test
    public void testMultiArgumentUnnestPreservesUncoveredArrayLength() throws Exception {
        String innerMultiArraySql =
                "select x from unnest_struct_tbl join unnest(arr_int, arr_int2) u(x, y) on arr_int2 is not null";
        assertColumns(innerMultiArraySql,
                ImmutableList.of(
                        Triple.of("array<int>", ImmutableList.of(path("arr_int", "*")), ImmutableList.of()),
                        Triple.of("array<int>", ImmutableList.of(path("arr_int2")), ImmutableList.of())));
        assertGenerateConjunctsPreserved(innerMultiArraySql, 1);

        String leftMultiArraySql =
                "select x from unnest_struct_tbl left join unnest(arr_int, arr_int2) u(x, y) on arr_int2 is not null";
        assertColumns(leftMultiArraySql,
                ImmutableList.of(
                        Triple.of("array<int>", ImmutableList.of(path("arr_int", "*")), ImmutableList.of()),
                        Triple.of("array<int>", ImmutableList.of(path("arr_int2")), ImmutableList.of())));
        assertGenerateConjunctsPreserved(leftMultiArraySql, 1);

        String prunedFirstUncoveredSecondSql =
                "select x.v from unnest_struct_tbl join unnest(a, arr_int) u(x, y) on arr_int is not null";
        assertColumns(prunedFirstUncoveredSecondSql,
                ImmutableList.of(
                        Triple.of("array<struct<v:int>>", ImmutableList.of(path("a", "*", "v")), ImmutableList.of()),
                        Triple.of("array<int>", ImmutableList.of(path("arr_int")), ImmutableList.of())));
        assertGenerateConjunctsPreserved(prunedFirstUncoveredSecondSql, 1);

        String secondArrayInnerOffsetSql =
                "select id, x from unnest_struct_tbl left join unnest(arr_int, nested_arr) u(x, y) "
                        + "on cardinality(y) > 0";
        assertColumns(secondArrayInnerOffsetSql,
                ImmutableList.of(
                        Triple.of("array<int>", ImmutableList.of(path("arr_int", "*")), ImmutableList.of()),
                        Triple.of("array<array<int>>",
                                ImmutableList.of(metaPath("nested_arr", "*", "OFFSET")),
                                ImmutableList.of())));
        assertGenerateConjunctsPreserved(secondArrayInnerOffsetSql, 1);

        String multiArrayNullCheckOnOutputStructSql =
                "select id from unnest_struct_tbl lateral view explode(a, b) t as g where g is not null";
        assertColumns(multiArrayNullCheckOnOutputStructSql,
                ImmutableList.of(
                        Triple.of("array<struct<v:int,w:int,z:int>>",
                                ImmutableList.of(path("a")),
                                ImmutableList.of()),
                        Triple.of("array<struct<v:int,w:int,z:int>>",
                                ImmutableList.of(path("b")),
                                ImmutableList.of())));
    }

    @Test
    public void testArraySortComparatorInGenerateConjunctKeepsValues() throws Exception {
        boolean oldShortCircuit = connectContext.getSessionVariable().shortCircuitEvaluation;
        connectContext.getSessionVariable().shortCircuitEvaluation = false;
        try {
            String comparatorOnSql = "select id from unnest_struct_tbl join unnest(arr_int) u(x) "
                    + "on element_at(array_sort("
                    + "(l, r) -> if(l is null, "
                    + "if(r is null, 0, element_at(r, 1)), "
                    + "if(r is null, element_at(l, 2), 0)), nested_arr), 1) is null";
            assertAllAccessPathsContain(comparatorOnSql,
                    ImmutableList.of(path("nested_arr", "*", "*"), metaPath("nested_arr", "*", "NULL")),
                    ImmutableList.of(metaPath("nested_arr", "*", "*", "NULL")));
            assertGenerateConjunctsPreserved(comparatorOnSql, 1);

            String comparatorProjectSql = "select element_at(array_sort("
                    + "(l, r) -> if(l is null, "
                    + "if(r is null, 0, element_at(r, 1)), "
                    + "if(r is null, element_at(l, 2), 0)), nested_arr), 1) is null "
                    + "from unnest_struct_tbl";
            assertAllAccessPathsContain(comparatorProjectSql,
                    ImmutableList.of(path("nested_arr", "*", "*"), metaPath("nested_arr", "*", "NULL")),
                    ImmutableList.of(metaPath("nested_arr", "*", "*", "NULL")));

            String rootContainerMetaOnMapValuesSql = "select cardinality(array_sort("
                    + "(l, r) -> if(cardinality(l) < cardinality(r), -1, 1), map_values(map_arr_col))) "
                    + "from map_array_tbl";
            assertAllAccessPathsContain(rootContainerMetaOnMapValuesSql,
                    ImmutableList.of(metaPath("map_arr_col", "OFFSET")),
                    ImmutableList.of());
        } finally {
            connectContext.getSessionVariable().shortCircuitEvaluation = oldShortCircuit;
        }
    }

    @Test
    public void testMapContainsUnderIsNullKeepsSearchArgumentFields() throws Exception {
        connectContext.getSessionVariable().setDisableNereidsExpressionRules("NORMALIZE_ELEMENT_AT");
        try {
            String onOrdinalKeySql = "select id from unnest_struct_tbl "
                    + "left join unnest(a, arr_int) u(x, y) "
                    + "on x.z = 2 and map_contains_key(m, element_at(x, 2)) is null";
            assertAllAccessPathsContain(onOrdinalKeySql,
                    ImmutableList.of(
                            path("a", "*", "w"),
                            path("a", "*", "z"),
                            path("arr_int"),
                            metaPath("m", "NULL")),
                    ImmutableList.of(path("a", "*", "v")));
            PhysicalGenerate<?> generate = assertGenerateConjunctsPreserved(onOrdinalKeySql, 2);
            List<String> selectors = collectStructElementAtSelectors(generate.getConjuncts());
            Assertions.assertTrue(selectors.contains("w"), "expected 'w' selector, found " + selectors);
            Assertions.assertTrue(selectors.contains("z"), "expected 'z' selector, found " + selectors);

            String onNamedKeySql = "select id from unnest_struct_tbl "
                    + "left join unnest(a, arr_int) u(x, y) "
                    + "on x.z = 2 and map_contains_key(m, x.w) is null";
            assertAllAccessPathsContain(onNamedKeySql,
                    ImmutableList.of(
                            path("a", "*", "w"),
                            path("a", "*", "z"),
                            path("arr_int"),
                            metaPath("m", "NULL")),
                    ImmutableList.of(path("a", "*", "v")));
            assertGenerateConjunctsPreserved(onNamedKeySql, 2);

            String mapContainsValueComplexSql = "select id from unnest_struct_tbl "
                    + "where m[1].z = 2 and map_contains_value(m, named_struct('v', 1, 'w', 2, 'z', 3)) is null";
            assertColumn(mapContainsValueComplexSql,
                    "map<int,struct<v:int,w:int,z:int>>",
                    ImmutableList.of(path("m", "*", "z"), path("m", "VALUES")),
                    ImmutableList.of(path("m", "*", "z"), path("m", "VALUES")));
        } finally {
            connectContext.getSessionVariable().setDisableNereidsExpressionRules("");
        }
    }

    @Test
    public void testStrictCompositeCastInGenerateConjunctRetainsPotentiallyFailingFields() throws Exception {
        boolean oldStrictCast = connectContext.getSessionVariable().enableStrictCast;
        connectContext.getSessionVariable().setDisableNereidsExpressionRules("NORMALIZE_ELEMENT_AT");
        try {
            String strictOnCastSql = "select id from unnest_struct_tbl join unnest(a) u(x) "
                    + "on element_at(cast(x as struct<v:tinyint, w:int, z:int>), 2) > 0";

            connectContext.getSessionVariable().enableStrictCast = true;
            assertColumn(strictOnCastSql,
                    "array<struct<v:int,w:int,z:int>>",
                    ImmutableList.of(path("a", "*")),
                    ImmutableList.of());
            PhysicalGenerate<?> strictGenerate = assertGenerateConjunctsPreserved(strictOnCastSql, 1);
            List<String> strictCastTypes = new ArrayList<>();
            for (Expression conjunct : strictGenerate.getConjuncts()) {
                conjunct.foreach(e -> {
                    if (e instanceof Cast) {
                        strictCastTypes.add(((Cast) e).getDataType().toSql());
                    }
                });
            }
            Assertions.assertTrue(strictCastTypes.contains("STRUCT<v:TINYINT,w:INT,z:INT>"),
                    "expected full strict cast target type, found " + strictCastTypes);

            String strictRenameCastSql =
                    "select element_at(element_at(cast(n as struct<a:int, b:struct<c:int, d:int>>), 2), 2) "
                            + "from unnest_struct_tbl";
            assertColumn(strictRenameCastSql,
                    "struct<payload:struct<v:int>>",
                    ImmutableList.of(path("n", "payload", "v")),
                    ImmutableList.of());
            assertPlanStructElementAtSelectors(strictRenameCastSql, ImmutableList.of("b", "d"));

            connectContext.getSessionVariable().enableStrictCast = false;
            assertColumn(strictOnCastSql,
                    "array<struct<w:int>>",
                    ImmutableList.of(path("a", "*", "w")),
                    ImmutableList.of());
            PhysicalGenerate<?> looseGenerate = assertGenerateConjunctsPreserved(strictOnCastSql, 1);
            List<String> looseSelectors = collectStructElementAtSelectors(looseGenerate.getConjuncts());
            Assertions.assertTrue(looseSelectors.contains("w"), "expected 'w' selector, found " + looseSelectors);
        } finally {
            connectContext.getSessionVariable().enableStrictCast = oldStrictCast;
            connectContext.getSessionVariable().setDisableNereidsExpressionRules("");
        }
    }

    @Test
    public void testIfCompositeBranchesUnderIsNullKeepCompatibleLayouts() throws Exception {
        boolean oldShortCircuit = connectContext.getSessionVariable().shortCircuitEvaluation;
        try {
            String ifOnSql = "select id from unnest_struct_tbl left join unnest(a, b) u(x, y) "
                    + "on x.z = 2 and if(id = 1, x, y) is null";

            connectContext.getSessionVariable().shortCircuitEvaluation = false;
            assertColumns(ifOnSql,
                    ImmutableList.of(
                            Triple.of("array<struct<v:int,w:int,z:int>>",
                                    ImmutableList.of(path("a", "*"), path("a", "*", "z")),
                                    ImmutableList.of()),
                            Triple.of("array<struct<v:int,w:int,z:int>>",
                                    ImmutableList.of(path("b", "*")),
                                    ImmutableList.of())));
            assertGenerateConjunctsPreserved(ifOnSql, 2);

            connectContext.getSessionVariable().shortCircuitEvaluation = true;
            assertColumns(ifOnSql,
                    ImmutableList.of(
                            Triple.of("array<struct<v:int,w:int,z:int>>",
                                    ImmutableList.of(path("a", "*"), path("a", "*", "z")),
                                    ImmutableList.of()),
                            Triple.of("array<struct<v:int,w:int,z:int>>",
                                    ImmutableList.of(path("b", "*")),
                                    ImmutableList.of())));
            assertGenerateConjunctsPreserved(ifOnSql, 2);
        } finally {
            connectContext.getSessionVariable().shortCircuitEvaluation = oldShortCircuit;
        }
    }

    @Test
    public void testNumericStructSelectorRewrittenToFieldNameWhenNormalizeDisabled() throws Exception {
        connectContext.getSessionVariable().setDisableNereidsExpressionRules("NORMALIZE_ELEMENT_AT");
        try {
            String onOrdinalSql =
                    "select id from unnest_struct_tbl join unnest(a) u(x) on element_at(x, 2) = 7 and x.z > 0";
            assertColumn(onOrdinalSql,
                    "array<struct<w:int,z:int>>",
                    ImmutableList.of(path("a", "*", "w"), path("a", "*", "z")),
                    ImmutableList.of());
            PhysicalGenerate<?> generate = assertGenerateConjunctsPreserved(onOrdinalSql, 2);
            List<String> onSelectors = collectStructElementAtSelectors(generate.getConjuncts());
            Assertions.assertTrue(onSelectors.contains("w"), "expected 'w' selector, found " + onSelectors);
            Assertions.assertTrue(onSelectors.contains("z"), "expected 'z' selector, found " + onSelectors);

            String projectOrdinalSql = "select element_at(s, 2), s.f3 from unnest_struct_tbl";
            assertColumn(projectOrdinalSql,
                    "struct<f2:int,f3:int>",
                    ImmutableList.of(path("s", "f2"), path("s", "f3")),
                    ImmutableList.of());
            assertPlanStructElementAtSelectors(projectOrdinalSql, ImmutableList.of("f2", "f3"));

            String whereOrdinalSql =
                    "select id from unnest_struct_tbl where element_at(s, 2) = 7 and s.f3 > 0";
            assertColumn(whereOrdinalSql,
                    "struct<f2:int,f3:int>",
                    ImmutableList.of(path("s", "f2"), path("s", "f3")),
                    ImmutableList.of(path("s", "f2"), path("s", "f3")));
            assertPlanStructElementAtSelectors(whereOrdinalSql, ImmutableList.of("f2", "f3"));

            String trailingOrdinalSql = "select element_at(s, 3) from unnest_struct_tbl";
            assertColumn(trailingOrdinalSql,
                    "struct<f3:int>",
                    ImmutableList.of(path("s", "f3")),
                    ImmutableList.of());
            assertPlanStructElementAtSelectors(trailingOrdinalSql, ImmutableList.of("f3"));

            String nestedCastOrdinalSql =
                    "select element_at(element_at(cast(n as struct<a:int, b:struct<c:int, d:int>>), 2), 2) "
                            + "from unnest_struct_tbl";
            assertColumn(nestedCastOrdinalSql,
                    "struct<payload:struct<v:int>>",
                    ImmutableList.of(path("n", "payload", "v")),
                    ImmutableList.of());
            assertPlanStructElementAtSelectors(nestedCastOrdinalSql, ImmutableList.of("b", "d"));
        } finally {
            connectContext.getSessionVariable().setDisableNereidsExpressionRules("");
        }
    }

    @Test
    public void testExplodeMap() throws Exception {
        assertColumn("select 100 from tbl lateral view explode_map(s.data[1]) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*")),
                ImmutableList.of()
        );

        assertColumn("select item from tbl lateral view explode_map(s.data[1]) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*")),
                ImmutableList.of()
        );

        assertColumn("select item.col1 from tbl lateral view explode_map(s.data[1]) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS")),
                ImmutableList.of()
        );

        assertColumn("select item.col2.a from tbl lateral view explode_map(s.data[1]) t as item",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "a")),
                ImmutableList.of()
        );

        assertColumn("select item.col2.b from tbl lateral view explode_map(s.data[1]) t as item",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );

        assertColumn("select item.col1, item.col2.b from tbl lateral view explode_map(s.data[1]) t as item",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS"), path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );

        assertColumn("select k, v.b from tbl lateral view explode_map(s.data[1]) t as k, v",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "KEYS"), path("s", "data", "*", "VALUES", "b")),
                ImmutableList.of()
        );
    }

    @Test
    public void testPosExplode() throws Exception {
        assertColumn("select 100 from tbl lateral view posexplode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data")),
                ImmutableList.of()
        );

        assertColumn("select item from tbl lateral view posexplode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data")),
                ImmutableList.of()
        );

        assertColumn("select item.col1[1].a from tbl lateral view posexplode(s.data) t as item",
                "struct<data:array<map<int,struct<a:int>>>>",
                ImmutableList.of(path("s", "data", "*", "*", "a")),
                ImmutableList.of()
        );

        assertColumn("select item from tbl lateral view posexplode(s.data, s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data")),
                ImmutableList.of()
        );

        assertColumn("select item.pos from tbl lateral view posexplode(s.data, s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data")),
                ImmutableList.of()
        );

        assertColumn("select item.pos, item.col1[1].b from tbl lateral view posexplode(s.data) t as item",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "*", "b")),
                ImmutableList.of()
        );

        assertColumn("select item.pos, item.col1[1].b, item.col2[1].b from tbl lateral view posexplode(s.data, s.data) t as item",
                "struct<data:array<map<int,struct<b:double>>>>",
                ImmutableList.of(path("s", "data", "*", "*", "b")),
                ImmutableList.of()
        );

        assertColumn("select item.pos, item.col1[1].b from tbl lateral view posexplode(s.data, s.data) t as item",
                "struct<data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s", "data"), path("s", "data", "*", "*", "b")),
                ImmutableList.of()
        );
    }

    @Test
    public void testUnion() throws Throwable {
        assertColumn("select coalesce(element_at(s, 'city'), 'abc') from (select s from tbl union all select null)a",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );

        assertColumn("select * from (select coalesce(element_at(s, 'city'), 'abc') from tbl union all select null)a",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );
    }

    @Test
    public void testCteAndUnion() throws Throwable {
        assertColumn("with t as (select id, s from tbl) select element_at(s, 'city') from (select * from t union all select 1, null) tmp",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );

        assertColumn("with t as (select id, s from tbl) select * from (select element_at(s, 'city') from t union all select null) tmp",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );
    }

    @Test
    public void testDereference() throws Exception {
        assertColumn("select s.city from tbl",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );
    }

    @Test
    public void testPushDownThroughJoin() {
        PlanChecker.from(connectContext)
                .analyze("select coalesce(element_at(s, 'city'), 'abc') from (select * from tbl)a join (select 100 id, 'f1' name)b on a.id=b.id")
                .rewrite()
                .matches(
                    logicalResultSink(
                        logicalProject(
                            logicalJoin(
                                logicalProject(
                                    logicalFilter(
                                        logicalOlapScan()
                                    )
                                ).when(p -> {
                                    // the one-row relation's constant `id` is propagated into the
                                    // left side (`id = 100` pushed into the filter below), so the
                                    // project above the filter only keeps the pushed-down access
                                    Assertions.assertEquals(1, p.getProjects().size());
                                    Assertions.assertTrue(p.getProjects().get(0) instanceof Alias
                                            && p.getProjects().get(0).child(0) instanceof ElementAt);
                                    return true;
                                }),
                                logicalOneRowRelation()
                            )
                        ).when(p -> {
                            Assertions.assertTrue(p.getProjects().size() == 1 && p.getProjects().get(0) instanceof Alias
                                    && p.getProjects().get(0).child(0) instanceof Coalesce
                                    && p.getProjects().get(0).child(0).child(0) instanceof Slot);
                            return true;
                        })
                    )
                );
    }

    @Test
    public void testAggregate() throws Exception {
        assertColumn("select count(element_at(s, 'city')) from tbl",
                "struct<city:text>",
                ImmutableList.of(path("s", "city")),
                ImmutableList.of()
        );
    }

    @Test
    public void testJoin() throws Exception {
        assertColumns("select 100 from tbl t1 join tbl t2 on element_at(t1.s, 'city')=element_at(t2.s, 'city')",
                ImmutableList.of(
                        Triple.of(
                                "struct<city:text>",
                                ImmutableList.of(path("s", "city")),
                                ImmutableList.of()
                        ),
                        Triple.of(
                                "struct<city:text>",
                                ImmutableList.of(path("s", "city")),
                                ImmutableList.of()
                        )
                )
        );
    }

    @Test
    public void testPushDownThroughWindow() {
        PlanChecker.from(connectContext)
                .analyze("select element_at(s, 'city'), r from (select s, rank() over(partition by id) r from tbl t)a")
                .rewrite()
                .matches(
                    logicalResultSink(
                        logicalProject(
                            logicalWindow(
                                logicalProject(
                                    logicalOlapScan()
                                ).when(p -> {
                                    Assertions.assertEquals(2, p.getProjects().size());
                                    Assertions.assertTrue(p.getProjects().stream()
                                            .anyMatch(o -> o instanceof Alias && o.child(0) instanceof ElementAt));
                                    return true;
                                })
                            )
                        ).when(p -> {
                            Assertions.assertTrue(p.getProjects().size() == 2
                                    && (p.getProjects().get(0) instanceof SlotReference
                                        || (p.getProjects().get(0) instanceof Alias && p.getProjects().get(0).child(0) instanceof SlotReference)));
                            return true;
                        })
                    )
                );
    }

    @Test
    public void testPushDownThroughPartitionTopN() {
        PlanChecker.from(connectContext)
                .analyze("select element_at(s, 'city'), r from (select s, rank() over(partition by id) r from tbl t limit 10)a")
                .rewrite()
                .matches(
                    logicalResultSink(
                        logicalLimit(
                            logicalLimit(
                                logicalProject(
                                    logicalWindow(
                                        logicalPartitionTopN(
                                            logicalProject(
                                                    logicalOlapScan()
                                            ).when(p -> {
                                                Assertions.assertEquals(2, p.getProjects().size());
                                                Assertions.assertTrue(p.getProjects().stream()
                                                        .anyMatch(o -> o instanceof Alias && o.child(0) instanceof ElementAt));
                                                return true;
                                            })
                                        )
                                    )
                                ).when(p -> {
                                    Assertions.assertTrue(p.getProjects().size() == 2
                                            && (p.getProjects().get(0) instanceof SlotReference
                                                || p.getProjects().get(0) instanceof Alias && p.getProjects().get(0).child(0) instanceof SlotReference));
                                    return true;
                                })
                            )
                        )
                    )
                );
    }

    @Test
    public void testPushDownThroughUnion() {
        PlanChecker.from(connectContext)
                .analyze("select element_at(s, 'city') from (select id, s from tbl union all select 1, null) tmp")
                .rewrite()
                .matches(
                    logicalResultSink(
                        logicalUnion(
                            logicalProject(
                                logicalOlapScan()
                            ).when(p -> {
                                Assertions.assertEquals(1, p.getProjects().size());
                                Assertions.assertInstanceOf(ElementAt.class, p.getProjects().get(0).child(0));
                                return true;
                            })
                        ).when(u -> {
                            Assertions.assertEquals(1, u.getConstantExprsList().size());
                            Assertions.assertInstanceOf(NullLiteral.class, u.getConstantExprsList().get(0).get(0).child(0));
                            return true;
                        })
                    )
                );
    }

    @Test
    public void testVariantSubPathConstructionOrder() {
        SlotReference root = new SlotReference("v", VariantType.INSTANCE);
        List<String> subPath = ImmutableList.of("a", "b", "c");

        Expression expression = VariantSubPathPruning.constructElementAt(root, subPath);

        Assertions.assertInstanceOf(ElementAt.class, expression);
        Pair<SlotReference, List<String>> extracted = VariantSubPathPruning.extractSlotToSubPathPair(
                (ElementAt) expression);
        Assertions.assertEquals(root, extracted.first);
        Assertions.assertEquals(subPath, extracted.second);
    }

    @Test
    public void testDataTypeAccessTree() {
        List<Pair<SlotReference, DataTypeAccessTree>> trees = getDataTypeAccessTrees(
                "select element_at(s, 'city') from (select id, s from tbl union all select 1, null) tmp");

        Assertions.assertEquals(1, trees.size());
        DataTypeAccessTree tree = trees.get(0).second;
        Assertions.assertEquals(NullType.INSTANCE, tree.getType());
        Assertions.assertEquals(1, tree.getChildren().size());
        Assertions.assertEquals("STRUCT<city:TEXT>", tree.getChildren().get("s").getType().toSql());

        SlotReference slot = trees.get(0).first;
        Type columnType = slot.getOriginalColumn().get().getType();
        Assertions.assertEquals("struct<city:text,data:array<map<int,struct<a:int,b:double>>>>", columnType.toSql());

        setAccessPathAndAssertType(slot, ImmutableList.of("s", "city"), "STRUCT<city:TEXT>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT,b:DOUBLE>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT,b:DOUBLE>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "KEYS"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT,b:DOUBLE>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "VALUES"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT,b:DOUBLE>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "VALUES", "a"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "VALUES", "b"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<b:DOUBLE>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "*"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT,b:DOUBLE>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "*", "a"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<a:INT>>>>");
        setAccessPathAndAssertType(slot, ImmutableList.of("s", "data", "*", "*", "b"),
                "STRUCT<data:ARRAY<MAP<INT,STRUCT<b:DOUBLE>>>>");

        setAccessPathsAndAssertType(slot,
                ImmutableList.of(
                        ImmutableList.of("s", "data", "*", "*", "b"),
                        ImmutableList.of("s", "city")
                ),
                "STRUCT<city:TEXT,data:ARRAY<MAP<INT,STRUCT<b:DOUBLE>>>>"
        );
    }

    @Test
    public void testDataTypeAccessTreeKeepsVariantTerminalPath() {
        StructType type = new StructType(ImmutableList.of(
                new StructField("payload", VariantType.INSTANCE, true, "")));
        SlotReference slot = new SlotReference("info", type);
        DataTypeAccessTree tree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.DATA);

        tree.setAccessByPath(ImmutableList.of("info", "payload", "typed_col"), 0,
                ColumnAccessPathType.DATA);

        DataType prunedType = tree.pruneDataType().get();
        Assertions.assertInstanceOf(StructType.class, prunedType);
        Assertions.assertEquals(VariantType.INSTANCE,
                ((StructType) prunedType).getFields().get(0).getDataType());
    }

    @Test
    public void testDataPathNamedLikeMetadataComponent() {
        StructType structType = new StructType(ImmutableList.of(
                new StructField("NULL", StringType.INSTANCE, true, ""),
                new StructField("OFFSET", StringType.INSTANCE, true, "")));
        SlotReference slot = new SlotReference("s", structType);

        DataTypeAccessTree nullFieldTree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.DATA);
        nullFieldTree.setAccessByPath(ImmutableList.of("s", "NULL"), 0, ColumnAccessPathType.DATA);
        Assertions.assertEquals("STRUCT<`null`:TEXT>", nullFieldTree.pruneDataType().get().toSql());

        DataTypeAccessTree offsetFieldTree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.DATA);
        offsetFieldTree.setAccessByPath(ImmutableList.of("s", "OFFSET"), 0, ColumnAccessPathType.DATA);
        Assertions.assertEquals("STRUCT<offset:TEXT>", offsetFieldTree.pruneDataType().get().toSql());

        DataTypeAccessTree nullMetadataTree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.META);
        nullMetadataTree.setAccessByPath(
                ImmutableList.of("s", "NULL", "NULL"), 0, ColumnAccessPathType.META);
        Assertions.assertEquals("STRUCT<`null`:TEXT>", nullMetadataTree.pruneDataType().get().toSql());

        DataTypeAccessTree offsetMetadataTree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.META);
        offsetMetadataTree.setAccessByPath(
                ImmutableList.of("s", "OFFSET", "OFFSET"), 0, ColumnAccessPathType.META);
        Assertions.assertEquals("STRUCT<offset:TEXT>", offsetMetadataTree.pruneDataType().get().toSql());

        CollectAccessPathResult dataPath = new CollectAccessPathResult(
                ImmutableList.of("s", "NULL"), false, ColumnAccessPathType.DATA);
        CollectAccessPathResult metadataPath = new CollectAccessPathResult(
                ImmutableList.of("s", "NULL"), false, ColumnAccessPathType.META);
        Assertions.assertNotEquals(dataPath, metadataPath);
    }

    @Test
    public void testMetadataPathBelowSameNamedStructField() throws Exception {
        assertColumn("select 1 from meta_name_tbl where element_at(s, 'NULL') is null",
                "struct<null:text>",
                ImmutableList.of(metaPath("s", "null", "NULL")),
                ImmutableList.of(metaPath("s", "null", "NULL")));

        assertColumn("select length(element_at(s, 'OFFSET')) from meta_name_tbl",
                "struct<offset:text>",
                ImmutableList.of(metaPath("s", "offset", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testWithVariant() throws Exception {
        connectContext.getSessionVariable().enableDecimal256 = true;

        createTable("CREATE TABLE test.`table_20_undef_partitions2_keys3_properties4_distributed_by56` (\n"
                + "  `col_tinyint_undef_signed_index_inverted` tinyint NULL,\n"
                + "  `col_smallint_undef_signed_not_null_index_inverted` smallint NOT NULL,\n"
                + "  `pk` int NULL,\n"
                + "  `col_int_undef_signed` int NULL,\n"
                + "  `col_bigint_undef_signed` bigint NULL,\n"
                + "  `col_decimal_10_0__undef_signed` decimal(10,0) NULL,\n"
                + "  `col_largeint_undef_signed` largeint NULL,\n"
                + "  `col_boolean_undef_signed` boolean NULL,\n"
                + "  `col_boolean_undef_signed_not_null` boolean NOT NULL,\n"
                + "  `col_tinyint_undef_signed` tinyint NULL,\n"
                + "  `col_tinyint_undef_signed_not_null` tinyint NOT NULL,\n"
                + "  `col_tinyint_undef_signed_not_null_index_inverted` tinyint NOT NULL,\n"
                + "  `col_smallint_undef_signed` smallint NULL,\n"
                + "  `col_smallint_undef_signed_index_inverted` smallint NULL,\n"
                + "  `col_smallint_undef_signed_not_null` smallint NOT NULL,\n"
                + "  `col_int_undef_signed_index_inverted` int NULL,\n"
                + "  `col_int_undef_signed_not_null` int NOT NULL,\n"
                + "  `col_int_undef_signed_not_null_index_inverted` int NOT NULL,\n"
                + "  `col_bigint_undef_signed_index_inverted` bigint NULL,\n"
                + "  `col_bigint_undef_signed_not_null` bigint NOT NULL,\n"
                + "  `col_bigint_undef_signed_not_null_index_inverted` bigint NOT NULL,\n"
                + "  `col_largeint_undef_signed_not_null` largeint NOT NULL,\n"
                + "  `col_decimal_10_0__undef_signed_index_inverted` decimal(10,0) NULL,\n"
                + "  `col_decimal_10_0__undef_signed_not_null` decimal(10,0) NOT NULL,\n"
                + "  `col_decimal_10_0__undef_signed_not_null_index_inverted` decimal(10,0) NOT NULL,\n"
                + "  `col_decimal_16_10__undef_signed` decimal(16,10) NULL,\n"
                + "  `col_decimal_16_10__undef_signed_index_inverted` decimal(16,10) NULL,\n"
                + "  `col_decimal_16_10__undef_signed_not_null` decimal(16,10) NOT NULL,\n"
                + "  `col_decimal_16_10__undef_signed_not_null_index_inverted` decimal(16,10) NOT NULL,\n"
                + "  `col_decimal_37__12__undef_signed` decimal(37,12) NULL,\n"
                + "  `col_decimal_37__12__undef_signed_index_inverted` decimal(37,12) NULL,\n"
                + "  `col_decimal_37__12__undef_signed_not_null` decimal(37,12) NOT NULL,\n"
                + "  `col_decimal_37__12__undef_signed_not_null_index_inverted` decimal(37,12) NOT NULL,\n"
                + "  `col_decimal_17_0__undef_signed` decimal(17,0) NULL,\n"
                + "  `col_decimal_17_0__undef_signed_index_inverted` decimal(17,0) NULL,\n"
                + "  `col_decimal_17_0__undef_signed_not_null` decimal(17,0) NOT NULL,\n"
                + "  `col_decimal_17_0__undef_signed_not_null_index_inverted` decimal(17,0) NOT NULL,\n"
                + "  `col_decimal_8_4__undef_signed` decimal(8,4) NULL,\n"
                + "  `col_decimal_8_4__undef_signed_index_inverted` decimal(8,4) NULL,\n"
                + "  `col_decimal_8_4__undef_signed_not_null` decimal(8,4) NOT NULL,\n"
                + "  `col_decimal_8_4__undef_signed_not_null_index_inverted` decimal(8,4) NOT NULL,\n"
                + "  `col_decimal_9_0__undef_signed` decimal(9,0) NULL,\n"
                + "  `col_decimal_9_0__undef_signed_index_inverted` decimal(9,0) NULL,\n"
                + "  `col_decimal_9_0__undef_signed_not_null` decimal(9,0) NOT NULL,\n"
                + "  `col_decimal_9_0__undef_signed_not_null_index_inverted` decimal(9,0) NOT NULL,\n"
                + "  `col_decimal_76__56__undef_signed` decimal(76,56) NULL,\n"
                + "  `col_decimal_76__56__undef_signed_index_inverted` decimal(76,56) NULL,\n"
                + "  `col_decimal_76__56__undef_signed_not_null` decimal(76,56) NOT NULL,\n"
                + "  `col_decimal_76__56__undef_signed_not_null_index_inverted` decimal(76,56) NOT NULL,\n"
                + "  `col_datetime_undef_signed` datetime NULL,\n"
                + "  `col_datetime_undef_signed_index_inverted` datetime NULL,\n"
                + "  `col_datetime_undef_signed_not_null` datetime NOT NULL,\n"
                + "  `col_datetime_undef_signed_not_null_index_inverted` datetime NOT NULL,\n"
                + "  `col_map_boolean__boolean__undef_signed` map<boolean,boolean> NULL,\n"
                + "  `col_map_boolean__boolean__undef_signed_not_null` map<boolean,boolean> NOT NULL,\n"
                + "  `col_map_tinyint__tinyint__undef_signed` map<tinyint,tinyint> NULL,\n"
                + "  `col_map_tinyint__tinyint__undef_signed_not_null` map<tinyint,tinyint> NOT NULL,\n"
                + "  `col_map_smallint__smallint__undef_signed` map<smallint,smallint> NULL,\n"
                + "  `col_map_smallint__smallint__undef_signed_not_null` map<smallint,smallint> NOT NULL,\n"
                + "  `col_map_int__int__undef_signed` map<int,int> NULL,\n"
                + "  `col_map_int__int__undef_signed_not_null` map<int,int> NOT NULL,\n"
                + "  `col_map_bigint__bigint__undef_signed` map<bigint,bigint> NULL,\n"
                + "  `col_map_bigint__bigint__undef_signed_not_null` map<bigint,bigint> NOT NULL,\n"
                + "  `col_map_largeint__largeint__undef_signed` map<largeint,largeint> NULL,\n"
                + "  `col_map_largeint__largeint__undef_signed_not_null` map<largeint,largeint> NOT NULL,\n"
                + "  `col_map_decimal_10_0___decimal_10_0___undef_signed` map<decimal(10,0),decimal(10,0)> NULL,\n"
                + "  `col_map_decimal_10_0___decimal_10_0___undef_signed_not_null` map<decimal(10,0),decimal(10,0)> NOT NULL,\n"
                + "  `col_map_decimal_16_10___decimal_16_10___undef_signed` map<decimal(16,10),decimal(16,10)> NULL,\n"
                + "  `col_map_decimal_16_10___decimal_16_10___undef_signed_not_null` map<decimal(16,10),decimal(16,10)> NOT NULL,\n"
                + "  `col_map_decimal_37__12___decimal_37__12___undef_signed` map<decimal(37,12),decimal(37,12)> NULL,\n"
                + "  `col_map_decimal_37__12___decimal_37__12___undef_signed_not_null` map<decimal(37,12),decimal(37,12)> NOT NULL,\n"
                + "  `col_map_decimal_8_4___decimal_8_4___undef_signed` map<decimal(8,4),decimal(8,4)> NULL,\n"
                + "  `col_map_decimal_8_4___decimal_8_4___undef_signed_not_null` map<decimal(8,4),decimal(8,4)> NOT NULL,\n"
                + "  `col_map_decimal_76__56___decimal_76__56___undef_signed` map<decimal(76,56),decimal(76,56)> NULL,\n"
                + "  `col_map_decimal_76__56___decimal_76__56___undef_signed_not_null` map<decimal(76,56),decimal(76,56)> NOT NULL,\n"
                + "  `col_map_char_255___boolean__undef_signed` map<character(255),boolean> NULL,\n"
                + "  `col_map_char_255___boolean__undef_signed_not_null` map<character(255),boolean> NOT NULL,\n"
                + "  `col_map_char_255___tinyint__undef_signed` map<character(255),tinyint> NULL,\n"
                + "  `col_map_char_255___tinyint__undef_signed_not_null` map<character(255),tinyint> NOT NULL,\n"
                + "  `col_map_varchar_255___int__undef_signed` map<varchar(255),int> NULL,\n"
                + "  `col_map_varchar_255___int__undef_signed_not_null` map<varchar(255),int> NOT NULL,\n"
                + "  `col_map_varchar_65533___largeint__undef_signed` map<varchar(65533),largeint> NULL,\n"
                + "  `col_map_varchar_65533___largeint__undef_signed_not_null` map<varchar(65533),largeint> NOT NULL,\n"
                + "  `col_map_string__decimal_10_0___undef_signed` map<text,decimal(10,0)> NULL,\n"
                + "  `col_map_string__decimal_10_0___undef_signed_not_null` map<text,decimal(10,0)> NOT NULL,\n"
                + "  `col_map_varchar_65533___decimal_76__50___undef_signed` map<varchar(65533),decimal(76,50)> NULL,\n"
                + "  `col_map_varchar_65533___decimal_76__50___undef_signed_not_null` map<varchar(65533),decimal(76,50)> NOT NULL,\n"
                + "  `col_map_date__boolean__undef_signed` map<date,boolean> NULL,\n"
                + "  `col_map_date__boolean__undef_signed_not_null` map<date,boolean> NOT NULL,\n"
                + "  `col_map_date__tinyint__undef_signed` map<date,tinyint> NULL,\n"
                + "  `col_map_date__tinyint__undef_signed_not_null` map<date,tinyint> NOT NULL,\n"
                + "  `col_map_date__smallint__undef_signed` map<date,smallint> NULL,\n"
                + "  `col_map_date__smallint__undef_signed_not_null` map<date,smallint> NOT NULL,\n"
                + "  `col_map_date__int__undef_signed` map<date,int> NULL,\n"
                + "  `col_map_date__int__undef_signed_not_null` map<date,int> NOT NULL,\n"
                + "  `col_map_datetime_6___bigint__undef_signed` map<datetime(6),bigint> NULL,\n"
                + "  `col_map_datetime_6___bigint__undef_signed_not_null` map<datetime(6),bigint> NOT NULL,\n"
                + "  `col_map_datetime_3___largeint__undef_signed` map<datetime(3),largeint> NULL,\n"
                + "  `col_map_datetime_3___largeint__undef_signed_not_null` map<datetime(3),largeint> NOT NULL,\n"
                + "  `col_map_datetime__decimal_76__50___undef_signed` map<datetime,decimal(76,50)> NULL,\n"
                + "  `col_map_datetime__decimal_76__50___undef_signed_not_null` map<datetime,decimal(76,50)> NOT NULL,\n"
                + "  `col_map_date__decimal_16_10___undef_signed` map<date,decimal(16,10)> NULL,\n"
                + "  `col_map_date__decimal_16_10___undef_signed_not_null` map<date,decimal(16,10)> NOT NULL,\n"
                + "  `col_map_date__decimal_37__12___undef_signed` map<date,decimal(37,12)> NULL,\n"
                + "  `col_map_date__decimal_37__12___undef_signed_not_null` map<date,decimal(37,12)> NOT NULL,\n"
                + "  `col_struct` struct<c_boolean:boolean,c_tinyint:tinyint,c_smallint:smallint,c_int:int,c_bigint:bigint,c_largeint:largeint,c_decimal_10_0:decimal(10,0),c_decimal_16_10:decimal(16,10),c_decimal_37_12:decimal(37,12),c_decimal_17_0:decimal(17,0),c_decimal_8_4:decimal(8,4),c_decimal_9_0:decimal(9,0),c_decimal_76_56:decimal(76,56)> NULL,\n"
                + "  `col_struct2` struct<c_boolean:boolean,c_tinyint:tinyint,c_smallint:smallint,c_int:int,c_bigint:bigint,c_largeint:largeint,c_decimal_10_0:decimal(10,0),c_decimal_16_10:decimal(16,10),c_decimal_37_12:decimal(37,12),c_decimal_17_0:decimal(17,0),c_decimal_8_4:decimal(8,4),c_decimal_9_0:decimal(9,0),c_decimal_76_56:decimal(76,56)> NOT NULL,\n"
                + "  `col_variant_undef_signed` variant NULL,\n"
                + "  `col_variant_undef_signed_not_null` variant NOT NULL,\n"
                + "  INDEX col_tinyint_undef_signed_index_inverted_idx (`col_tinyint_undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_tinyint_undef_signed_not_null_index_inverted_idx (`col_tinyint_undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_smallint_undef_signed_index_inverted_idx (`col_smallint_undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_smallint_undef_signed_not_null_index_inverted_idx (`col_smallint_undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_int_undef_signed_index_inverted_idx (`col_int_undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_int_undef_signed_not_null_index_inverted_idx (`col_int_undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_bigint_undef_signed_index_inverted_idx (`col_bigint_undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_bigint_undef_signed_not_null_index_inverted_idx (`col_bigint_undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_10_0__undef_signed_index_inverted_idx (`col_decimal_10_0__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_10_0__undef_signed_not_null_index_inverted_idx (`col_decimal_10_0__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_16_10__undef_signed_index_inverted_idx (`col_decimal_16_10__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_16_10__undef_signed_not_null_index_inverted_idx (`col_decimal_16_10__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_37__12__undef_signed_index_inverted_idx (`col_decimal_37__12__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_37__12__undef_signed_not_null_index_inverted_idx (`col_decimal_37__12__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_17_0__undef_signed_index_inverted_idx (`col_decimal_17_0__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_17_0__undef_signed_not_null_index_inverted_idx (`col_decimal_17_0__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_8_4__undef_signed_index_inverted_idx (`col_decimal_8_4__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_8_4__undef_signed_not_null_index_inverted_idx (`col_decimal_8_4__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_9_0__undef_signed_index_inverted_idx (`col_decimal_9_0__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_9_0__undef_signed_not_null_index_inverted_idx (`col_decimal_9_0__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_76__56__undef_signed_index_inverted_idx (`col_decimal_76__56__undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_decimal_76__56__undef_signed_not_null_index_inverted_idx (`col_decimal_76__56__undef_signed_not_null_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_datetime_undef_signed_index_inverted_idx (`col_datetime_undef_signed_index_inverted`) USING INVERTED,\n"
                + "  INDEX col_datetime_undef_signed_not_null_index_inverted_idx (`col_datetime_undef_signed_not_null_index_inverted`) USING INVERTED\n"
                + ") ENGINE=OLAP\n"
                + "DUPLICATE KEY(`col_tinyint_undef_signed_index_inverted`, `col_smallint_undef_signed_not_null_index_inverted`, `pk`, `col_int_undef_signed`, `col_bigint_undef_signed`, `col_decimal_10_0__undef_signed`, `col_largeint_undef_signed`)\n"
                + "PARTITION BY RANGE(`col_tinyint_undef_signed_index_inverted`, `col_smallint_undef_signed_not_null_index_inverted`)\n"
                + "(PARTITION p0 VALUES [(\"-128\", \"-32768\"), (\"0\", \"0\")),\n"
                + "PARTITION p1 VALUES [(\"0\", \"0\"), (\"10\", \"256\")),\n"
                + "PARTITION p2 VALUES [(\"10\", \"256\"), (\"50\", \"10240\")),\n"
                + "PARTITION p3 VALUES [(\"50\", \"10240\"), (\"100\", \"32767\")),\n"
                + "PARTITION p4 VALUES [(\"100\", \"32767\"), (MAXVALUE, MAXVALUE)))\n"
                + "DISTRIBUTED BY HASH(`pk`) BUCKETS 10\n"
                + "PROPERTIES (\n"
                + "\"replication_allocation\" = \"tag.location.default: 1\""
                + ")");

        PlanChecker.from(connectContext)
                .analyze("SELECT col_variant_undef_signed_not_null,\n"
                        + "          col_struct,\n"
                        + "          col_variant_undef_signed_not_null[\"c_map_largeint\"]\n"
                        + " FROM table_20_undef_partitions2_keys3_properties4_distributed_by56")
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();
    }

    private void setAccessPathAndAssertType(SlotReference slot, List<String> path, String expectedType) {
        setAccessPathsAndAssertType(slot, ImmutableList.of(path), expectedType);
    }

    private void setAccessPathsAndAssertType(SlotReference slot, List<List<String>> paths, String expectedType) {
        DataType columnType = DataType.fromCatalogType(slot.getOriginalColumn().get().getType());
        SlotReference originColumnTypeSlot = new SlotReference(slot.getName(), columnType);
        DataTypeAccessTree tree = DataTypeAccessTree.ofRoot(originColumnTypeSlot, ColumnAccessPathType.DATA);
        for (List<String> path : paths) {
            tree.setAccessByPath(path, 0, ColumnAccessPathType.DATA);
        }
        DataType dataType = tree.pruneDataType().get();
        Assertions.assertEquals(expectedType, dataType.toSql());
    }

    private List<Pair<SlotReference, DataTypeAccessTree>> getDataTypeAccessTrees(String sql) {
        Plan rewritePlan = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();

        List<Slot> output = ((LogicalOlapScan) rewritePlan.collect(LogicalOlapScan.class::isInstance)
                .iterator()
                .next())
                .getOutput();
        List<Pair<SlotReference, DataTypeAccessTree>> trees = new ArrayList<>();
        for (Slot slot : output) {
            if (slot.getDataType() instanceof NestedColumnPrunable) {
                DataTypeAccessTree dataTypeAccessTree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.DATA);
                trees.add(Pair.of((SlotReference) slot, dataTypeAccessTree));
            }
        }
        return trees;
    }

    private void assertColumn(String sql, String expectType,
            List<ColumnAccessPath> expectAllAccessPaths,
            List<ColumnAccessPath> expectPredicateAccessPaths) throws Exception {
        assertColumns(sql, expectType == null ? null : ImmutableList.of(Triple.of(expectType, expectAllAccessPaths, expectPredicateAccessPaths)));
    }

    /** Assert the physical plan contains a TRY_CAST of the given target type and no plain CAST of it. */
    private void assertTryCastPreserved(String sql, String expectTargetType) throws Exception {
        PhysicalPlan physicalPlan = collectComplexSlots(sql).first;
        List<String> casts = new ArrayList<>();
        physicalPlan.foreachUp(plan -> {
            for (Expression expression : ((PhysicalPlan) plan).getExpressions()) {
                expression.foreach(e -> {
                    if (e instanceof Cast) {
                        Cast cast = (Cast) e;
                        casts.add(cast.getClass().getSimpleName() + " -> " + cast.getDataType().toSql());
                    }
                });
            }
        });
        Assertions.assertTrue(casts.contains("TryCast -> " + expectTargetType),
                "expected TRY_CAST -> " + expectTargetType + " in the physical plan, but found " + casts);
        Assertions.assertFalse(casts.contains("Cast -> " + expectTargetType),
                "TRY_CAST was downgraded to a plain CAST: " + casts);
    }

    private PhysicalGenerate<?> assertGenerateConjunctsPreserved(String sql, int expectedConjunctCount)
            throws Exception {
        NereidsPlanner planner = (NereidsPlanner) executeNereidsSql(sql).planner();
        PhysicalPlan physicalPlan = planner.getPhysicalPlan();
        List<PhysicalGenerate<?>> generates = new ArrayList<>();
        physicalPlan.foreachUp(plan -> {
            if (plan instanceof PhysicalGenerate) {
                generates.add((PhysicalGenerate<?>) plan);
            }
        });
        Assertions.assertEquals(1, generates.size(), "expected one PhysicalGenerate in plan for: " + sql);
        PhysicalGenerate<?> generate = generates.get(0);
        Assertions.assertEquals(expectedConjunctCount, generate.getConjuncts().size(),
                "unexpected PhysicalGenerate conjuncts: " + generate.getConjuncts());

        List<TableFunctionNode> tableFunctionNodes = new ArrayList<>();
        for (PlanFragment fragment : planner.getFragments()) {
            tableFunctionNodes.addAll(
                    fragment.getPlanRoot().collectInCurrentFragment(TableFunctionNode.class::isInstance));
        }
        Assertions.assertEquals(1, tableFunctionNodes.size(),
                "expected one TableFunctionNode in fragments for: " + sql);
        Assertions.assertEquals(expectedConjunctCount, tableFunctionNodes.get(0).getExpandConjuncts().size(),
                "unexpected TableFunctionNode expand conjuncts: " + tableFunctionNodes.get(0).getExpandConjuncts());
        return generate;
    }

    private List<String> collectStructElementAtSelectors(Collection<? extends Expression> expressions) {
        List<String> selectors = new ArrayList<>();
        for (Expression expression : expressions) {
            expression.foreach(e -> {
                if (e instanceof ElementAt && ((ElementAt) e).child(0).getDataType() instanceof StructType) {
                    Expression index = ((ElementAt) e).child(1);
                    Assertions.assertFalse(index instanceof IntegerLikeLiteral,
                            "numeric struct selector survived pruning: " + e);
                    Assertions.assertTrue(index instanceof StringLiteral,
                            "expected StringLiteral selector, found: " + e);
                    selectors.add(((StringLiteral) index).getStringValue());
                }
            });
        }
        return selectors;
    }

    private void assertPlanStructElementAtSelectors(String sql, List<String> expectedSelectors) throws Exception {
        PhysicalPlan physicalPlan = collectComplexSlots(sql).first;
        List<String> selectors = new ArrayList<>();
        physicalPlan.foreachUp(plan -> selectors.addAll(
                collectStructElementAtSelectors(((PhysicalPlan) plan).getExpressions())));
        for (String expected : expectedSelectors) {
            Assertions.assertTrue(selectors.contains(expected),
                    "expected selector '" + expected + "' in " + selectors + " for: " + sql);
        }
    }

    private void assertAllAccessPathsContain(String sql, List<ColumnAccessPath> expectContainAllAccessPaths,
            List<ColumnAccessPath> expectNotContainAllAccessPaths) throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(sql);
        TreeSet<ColumnAccessPath> allAccessPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : result.second) {
            allAccessPaths.addAll(slotDescriptor.getAllAccessPaths());
        }
        for (ColumnAccessPath accessPath : expectContainAllAccessPaths) {
            Assertions.assertTrue(allAccessPaths.contains(accessPath),
                    "expected " + accessPath + " but allAccessPaths=" + allAccessPaths);
        }
        for (ColumnAccessPath accessPath : expectNotContainAllAccessPaths) {
            Assertions.assertFalse(allAccessPaths.contains(accessPath),
                    "expected NOT " + accessPath + " but allAccessPaths=" + allAccessPaths);
        }
    }

    private void assertColumns(String sql,
            List<Triple<String, List<ColumnAccessPath>, List<ColumnAccessPath>>> expectResults) throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(sql);
        PhysicalPlan physicalPlan = result.first;
        List<SlotDescriptor> slotDescriptors = result.second;
        if (expectResults == null) {
            Assertions.assertEquals(0, slotDescriptors.size());
            return;
        }

        Assertions.assertEquals(expectResults.size(), slotDescriptors.size());
        int slotIndex = 0;
        for (Triple<String, List<ColumnAccessPath>, List<ColumnAccessPath>> expectResult : expectResults) {
            String expectType = expectResult.left;
            List<ColumnAccessPath> expectAllAccessPaths = expectResult.middle;
            List<ColumnAccessPath> expectPredicateAccessPaths = expectResult.right;
            SlotDescriptor slotDescriptor = slotDescriptors.get(slotIndex++);
            Assertions.assertEquals(expectType, slotDescriptor.getType().toString());

            TreeSet<ColumnAccessPath> expectAllAccessPathSet = new TreeSet<>(expectAllAccessPaths);
            TreeSet<ColumnAccessPath> actualAllAccessPaths
                    = new TreeSet<>(slotDescriptor.getAllAccessPaths());
            Assertions.assertEquals(expectAllAccessPathSet, actualAllAccessPaths);

            TreeSet<ColumnAccessPath> expectPredicateAccessPathSet = new TreeSet<>(expectPredicateAccessPaths);
            TreeSet<ColumnAccessPath> actualPredicateAccessPaths
                    = new TreeSet<>(slotDescriptor.getPredicateAccessPaths());
            Assertions.assertEquals(expectPredicateAccessPathSet, actualPredicateAccessPaths);

            Map<Integer, DataType> slotIdToDataTypes = new LinkedHashMap<>();
            Consumer<Expression> assertHasSameType = e -> {
                if (e instanceof NamedExpression) {
                    DataType dataType = slotIdToDataTypes.get(((NamedExpression) e).getExprId().asInt());
                    if (dataType != null) {
                        Assertions.assertEquals(dataType, e.getDataType());
                    } else {
                        slotIdToDataTypes.put(((NamedExpression) e).getExprId().asInt(), e.getDataType());
                    }
                }
            };

            // assert same slot id has same type
            physicalPlan.foreachUp(plan -> {
                List<? extends Expression> expressions = ((PhysicalPlan) plan).getExpressions();
                for (Expression expression : expressions) {
                    expression.foreach(e -> {
                        assertHasSameType.accept((Expression) e);
                        if (e instanceof Alias && e.child(0) instanceof Slot) {
                            assertHasSameType.accept((Alias) e);
                        } else if (e instanceof ArrayItemReference) {
                            assertHasSameType.accept((ArrayItemReference) e);
                        }
                    });
                }

                if (plan instanceof PhysicalCTEConsumer) {
                    for (Entry<Slot, Collection<Slot>> kv : ((PhysicalCTEConsumer) plan).getProducerToConsumerSlotMap()
                            .asMap().entrySet()) {
                        Slot producerSlot = kv.getKey();
                        for (Slot consumerSlot : kv.getValue()) {
                            Assertions.assertEquals(producerSlot.getDataType(), consumerSlot.getDataType());
                        }
                    }
                } else if (plan instanceof PhysicalUnion) {
                    List<Slot> output = ((PhysicalUnion) plan).getOutput();
                    for (List<SlotReference> regularChildrenOutput : ((PhysicalUnion) plan).getRegularChildrenOutputs()) {
                        Assertions.assertEquals(output.size(), regularChildrenOutput.size());
                        for (int i = 0; i < output.size(); i++) {
                            Assertions.assertEquals(output.get(i).getDataType(), regularChildrenOutput.get(i).getDataType());
                        }
                    }
                }
            });
        }
    }

    // @Test
    // public void testStringLengthPruning() {

    @Test
    public void testStructIsNullPruning() throws Exception {
        // struct column IS NULL → null-only access, emit [s, NULL] path, type stays struct
        assertColumn("select 1 from tbl where s is null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "NULL")),
                ImmutableList.of(metaPath("s", "NULL")));
    }

    @Test
    public void testStructIsNotNullPruning() throws Exception {
        // struct column IS NOT NULL → same null-only access pattern
        assertColumn("select 1 from tbl where s is not null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(metaPath("s", "NULL")),
                ImmutableList.of(metaPath("s", "NULL")));
    }

    @Test
    public void testResolveStructFieldNullable() {
        StructType type = new StructType(ImmutableList.of(
                new StructField("not_null_f", StringType.INSTANCE, false, ""),
                new StructField("nullable_f", StringType.INSTANCE, true, "")
        ));
        // String-like literal: select by name
        StructField notNullField = AccessPathExpressionCollector.resolveStructField(
                type, new org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral("not_null_f"));
        Assertions.assertNotNull(notNullField);
        Assertions.assertFalse(notNullField.isNullable());

        StructField nullableField = AccessPathExpressionCollector.resolveStructField(
                type, new org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral("nullable_f"));
        Assertions.assertNotNull(nullableField);
        Assertions.assertTrue(nullableField.isNullable());

        // Integer-like literal: select by 1-based index
        StructField fieldByIndex = AccessPathExpressionCollector.resolveStructField(
                type, new org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral(1));
        Assertions.assertNotNull(fieldByIndex);
        Assertions.assertEquals("not_null_f", fieldByIndex.getName());
        Assertions.assertFalse(fieldByIndex.isNullable());

        // Out-of-bounds index returns null
        StructField outOfBounds = AccessPathExpressionCollector.resolveStructField(
                type, new org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral(99));
        Assertions.assertNull(outOfBounds);

        // These ordinals have low bits equal to one. Resolve the original value before pruning.
        for (String value : List.of("4294967297", "-18446744073709551615")) {
            Assertions.assertNull(AccessPathExpressionCollector.resolveStructField(type,
                    new org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral(
                            new java.math.BigInteger(value))));
        }
        // The path must use the schema name, even when the query uses different letter case.
        StructField caseInsensitive = AccessPathExpressionCollector.resolveStructField(type,
                new org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral("NOT_NULL_F"));
        Assertions.assertNotNull(caseInsensitive);
        Assertions.assertEquals("not_null_f", caseInsensitive.getName());

        // Non-literal returns null
        StructField nonLiteral = AccessPathExpressionCollector.resolveStructField(
                type, NullLiteral.INSTANCE);
        Assertions.assertNull(nonLiteral);
    }

    @Test
    public void testScalarIsNullProducesMetaPath() {
        SlotReference slot = rewriteAndFindScanSlot("select 1 from tbl where id is null", "id", false);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("id", "NULL"))),
                new TreeSet<>(slot.getAllAccessPaths().get()));
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("id", "NULL"))),
                new TreeSet<>(slot.getPredicateAccessPaths().get()));
    }

    @Test
    public void testStructIsNullMixedAccess() throws Exception {
        // Predicate metadata paths stay typed in allPaths even when another child needs data.
        assertColumn("select element_at(s, 'city') from tbl where s is null",
                "struct<city:text>",
                ImmutableList.of(path("s", "city"), metaPath("s", "NULL")),
                ImmutableList.of(metaPath("s", "NULL")));

        assertColumn("select s from tbl where element_at(s, 'city') is null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(path("s")),
                ImmutableList.of(metaPath("s", "city", "NULL")));

        // This shape is closer to the production bug: one predicate needs the parent
        // null map, another predicate needs a child null map, and the projection needs
        // a different child data path. Keep all three requirements independent.
        assertColumn("select element_at(s, 'data') from tbl "
                        + "where s is null or element_at(s, 'city') is null",
                "struct<city:text,data:array<map<int,struct<a:int,b:double>>>>",
                ImmutableList.of(
                        path("s", "data"),
                        metaPath("s", "NULL"),
                        metaPath("s", "city", "NULL")),
                ImmutableList.of(metaPath("s", "NULL"), metaPath("s", "city", "NULL")));
    }

    @Test
    public void testStringLengthPruning() throws Exception {
        // ── Case 1: length(str_col) only ─ offset-only optimization applied ──────────
        assertStringColumn(
                "select length(str_col) from str_tbl",
                "str_col",
                true,
                ImmutableList.of(metaPath("str_col", "OFFSET")));

        // ── Case 2: length(str_col) + direct projection of str_col ─ suppressed ─────
        assertStringColumn(
                "select length(str_col), str_col from str_tbl",
                "str_col",
                false,
                ImmutableList.of());

        // ── Case 3: length(str_col) + substr(str_col, …) ─ suppressed ───────────────
        assertStringColumn(
                "select length(str_col), substr(str_col, 2) from str_tbl",
                "str_col",
                false,
                ImmutableList.of());

        // ── Case 4: length applied to a struct field ─ metadata-only field read ────
        // c_struct has {f1:int, f3:string}; only f3 accessed offset-only →
        // pruned type is struct<f3:text>, access path is META(["c_struct","f3","OFFSET"])
        assertColumn(
                "select length(element_at(c_struct, 'f3')) from str_tbl",
                "struct<f3:text>",
                ImmutableList.of(metaPath("c_struct", "f3", "OFFSET")),
                ImmutableList.of());

        // ── Case 5: length(struct field) + direct read of same field ─ suppressed ───
        // Both the full-data path ["c_struct","f3"] and offset path ["c_struct","f3","offset"]
        // are recorded; f3 pruneDataType() sees accessAll=true → returns text (not bigint).
        assertColumn(
                "select length(element_at(c_struct, 'f3')), element_at(c_struct, 'f3') from str_tbl",
                "struct<f3:text>",
                ImmutableList.of(path("c_struct", "f3"), metaPath("c_struct", "f3", "OFFSET")),
                ImmutableList.of());

        assertColumn(
                "select length(map_keys(map_col)[1]) from str_tbl",
                "map<text,text>",
                ImmutableList.of(metaPath("map_col", "KEYS", "OFFSET")),
                ImmutableList.of());

        assertColumn(
                "select length(map_values(map_col)[1]) from str_tbl",
                "map<text,text>",
                ImmutableList.of(metaPath("map_col", "VALUES", "OFFSET")),
                ImmutableList.of());
    }

    @Test
    public void testNonOlapMetadataAccessPathFallback() {
        List<CollectAccessPathResult> normalizedAccessPaths =
                AccessPathPlanCollector.normalizeDataSkippingOnlyAccessPaths(ImmutableList.of(
                        new CollectAccessPathResult(
                                ImmutableList.of("s", "city", "NULL"), true, ColumnAccessPathType.META),
                        new CollectAccessPathResult(
                                ImmutableList.of("s", "city", "NULL"), true, ColumnAccessPathType.DATA),
                        new CollectAccessPathResult(
                                ImmutableList.of("s", "NULL"), false, ColumnAccessPathType.DATA),
                        new CollectAccessPathResult(
                                ImmutableList.of("s", "OFFSET"), false, ColumnAccessPathType.DATA),
                        new CollectAccessPathResult(
                                ImmutableList.of("s", "city"), false, ColumnAccessPathType.DATA)));

        Assertions.assertEquals(5, normalizedAccessPaths.size());
        Assertions.assertEquals(ImmutableList.of("s", "city"), normalizedAccessPaths.get(0).getPath());
        Assertions.assertTrue(normalizedAccessPaths.get(0).isPredicate());
        Assertions.assertEquals(ColumnAccessPathType.DATA, normalizedAccessPaths.get(0).getType());
        Assertions.assertEquals(ImmutableList.of("s", "city", "NULL"), normalizedAccessPaths.get(1).getPath());
        Assertions.assertTrue(normalizedAccessPaths.get(1).isPredicate());
        Assertions.assertEquals(ColumnAccessPathType.DATA, normalizedAccessPaths.get(1).getType());
        Assertions.assertEquals(ImmutableList.of("s", "NULL"), normalizedAccessPaths.get(2).getPath());
        Assertions.assertEquals(ImmutableList.of("s", "OFFSET"), normalizedAccessPaths.get(3).getPath());
        Assertions.assertEquals(ImmutableList.of("s", "city"), normalizedAccessPaths.get(4).getPath());
    }

    @Test
    public void testMvRewritePlanFragmentSkipsNullOnlyAccessPath() {
        SlotReference normalSlot = rewriteAndFindScanSlot(
                "select 1 from str_tbl where str_col is not null", "str_col", false);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("str_col", "NULL"))),
                new TreeSet<>(normalSlot.getAllAccessPaths().get()));
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("str_col", "NULL"))),
                new TreeSet<>(normalSlot.getPredicateAccessPaths().get()));

        // MV fragment: IS NULL degrades to full column read via default visitor.
        // [str_col] full-access path passes shouldSkipAccessInfo → no pruning.
        SlotReference fragmentSlot = rewriteAndFindScanSlot(
                "select 1 from str_tbl where str_col is not null", "str_col", true);
        assertNoAccessPaths(fragmentSlot);

        SlotReference nestedNormalSlot = rewriteAndFindScanSlot(
                "select 1 from tbl where element_at(s, 'city') is not null", "s", false);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("s", "city", "NULL"))),
                new TreeSet<>(nestedNormalSlot.getAllAccessPaths().get()));
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("s", "city", "NULL"))),
                new TreeSet<>(nestedNormalSlot.getPredicateAccessPaths().get()));

        // MV fragment: IS NULL degrades to element_at via default visitor,
        // producing [s, city] data path. struct is NestedColumnPrunable so
        // pruning to struct<city:text> is safe — no meta suffix remains.
        SlotReference nestedFragmentSlot = rewriteAndFindScanSlot(
                "select 1 from tbl where element_at(s, 'city') is not null", "s", true);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(path("s", "city"))),
                new TreeSet<>(nestedFragmentSlot.getAllAccessPaths().get()));
        Assertions.assertTrue(!nestedFragmentSlot.getPredicateAccessPaths().isPresent()
                || nestedFragmentSlot.getPredicateAccessPaths().get().isEmpty());
    }

    @Test
    public void testMvRewritePlanFragmentSkipsOffsetOnlyAccessPath() {
        SlotReference normalSlot = rewriteAndFindScanSlot(
                "select 1 from str_tbl where length(str_col) > 0", "str_col", false);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("str_col", "OFFSET"))),
                new TreeSet<>(normalSlot.getAllAccessPaths().get()));
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("str_col", "OFFSET"))),
                new TreeSet<>(normalSlot.getPredicateAccessPaths().get()));

        SlotReference fragmentSlot = rewriteAndFindScanSlot(
                "select 1 from str_tbl where length(str_col) > 0", "str_col", true);
        assertNoAccessPaths(fragmentSlot);

        SlotReference nestedNormalSlot = rewriteAndFindScanSlot(
                "select 1 from str_tbl where length(element_at(c_struct, 'f3')) > 0",
                "c_struct", false);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("c_struct", "f3", "OFFSET"))),
                new TreeSet<>(nestedNormalSlot.getAllAccessPaths().get()));
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(metaPath("c_struct", "f3", "OFFSET"))),
                new TreeSet<>(nestedNormalSlot.getPredicateAccessPaths().get()));

        // MV fragment: length() degrades to element_at via default visitor,
        // producing [c_struct, f3] data path without OFFSET suffix.
        SlotReference nestedFragmentSlot = rewriteAndFindScanSlot(
                "select 1 from str_tbl where length(element_at(c_struct, 'f3')) > 0",
                "c_struct", true);
        Assertions.assertEquals(
                new TreeSet<>(ImmutableList.of(path("c_struct", "f3"))),
                new TreeSet<>(nestedFragmentSlot.getAllAccessPaths().get()));
        Assertions.assertTrue(!nestedFragmentSlot.getPredicateAccessPaths().isPresent()
                || nestedFragmentSlot.getPredicateAccessPaths().get().isEmpty());
    }

    /**
      * Verify that a specific string-typed column in the rewritten LogicalOlapScan either has
      * BigIntType (offset-only optimization applied) or retains its original string type (suppressed).
      *
      * @param sql              query to analyze and rewrite
      * @param columnName       name of the string column to inspect
      * @param expectOptimized  true → expect BigIntType + access paths; false → expect string type
      * @param expectAllPaths   expected access paths when {@code expectOptimized} is true
      */
    private void assertStringColumn(String sql, String columnName,
            boolean expectOptimized, List<ColumnAccessPath> expectAllPaths) {
        Plan rewritePlan = PlanChecker.from(connectContext)
                .analyze(sql)
                .rewrite()
                .getCascadesContext()
                .getRewritePlan();

        LogicalOlapScan scan = rewritePlan.collect(LogicalOlapScan.class::isInstance)
                .stream()
                .map(p -> (LogicalOlapScan) p)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No LogicalOlapScan in plan for: " + sql));

        for (Slot slot : scan.getOutput()) {
            if (!slot.getName().equalsIgnoreCase(columnName)) {
                continue;
            }
            SlotReference slotRef = (SlotReference) slot;
            if (expectOptimized) {
                Optional<List<ColumnAccessPath>> allPaths = slotRef.getAllAccessPaths();
                Assertions.assertTrue(allPaths.isPresent() && !allPaths.get().isEmpty(),
                        "Slot '" + columnName + "' should have access paths set");
                Assertions.assertEquals(
                        new TreeSet<>(expectAllPaths),
                        new TreeSet<>(allPaths.get()),
                        "Unexpected access paths for slot '" + columnName + "'");
            } else {
                Assertions.assertNotEquals(BigIntType.INSTANCE, slotRef.getDataType(),
                        "Slot '" + columnName + "' should NOT be BigIntType (optimization suppressed)");
            }
            return;
        }
        Assertions.fail("Column '" + columnName + "' not found in LogicalOlapScan output for: " + sql);
    }

    private SlotReference rewriteAndFindScanSlot(String sql, String columnName,
            boolean materializedViewRewritePlanFragment) {
        PlanChecker planChecker = PlanChecker.from(connectContext).analyze(sql);
        planChecker.getCascadesContext().setMaterializedViewRewritePlanFragment(materializedViewRewritePlanFragment);
        Plan rewritePlan = planChecker.rewrite().getCascadesContext().getRewritePlan();
        LogicalOlapScan scan = rewritePlan.collect(LogicalOlapScan.class::isInstance)
                .stream()
                .map(p -> (LogicalOlapScan) p)
                .findFirst()
                .orElseThrow(() -> new AssertionError("No LogicalOlapScan in plan for: " + sql));
        return scan.getOutput().stream()
                .filter(slot -> slot.getName().equalsIgnoreCase(columnName))
                .map(slot -> (SlotReference) slot)
                .findFirst()
                .orElseThrow(() -> new AssertionError("Column '" + columnName
                        + "' not found in LogicalOlapScan output for: " + sql));
    }

    private void assertNoAccessPaths(SlotReference slot) {
        String slotDebugInfo = String.format(
                "slot=%s, name=%s, exprId=%s, qualifier=%s, dataType=%s, nullable=%s, "
                        + "subPath=%s, originalColumn=%s, allAccessPaths=%s, "
                        + "predicateAccessPaths=%s, displayAllAccessPaths=%s, "
                        + "displayPredicateAccessPaths=%s",
                slot, slot.getName(), slot.getExprId(), slot.getQualifier(), slot.getDataType(),
                slot.nullable(), slot.getSubPath(), slot.getOriginalColumn().map(Object::toString),
                slot.getAllAccessPaths(), slot.getPredicateAccessPaths(),
                slot.getDisplayAllAccessPaths(), slot.getDisplayPredicateAccessPaths());
        Assertions.assertTrue(!slot.getAllAccessPaths().isPresent() || slot.getAllAccessPaths().get().isEmpty(),
                slotDebugInfo);
        Assertions.assertTrue(!slot.getPredicateAccessPaths().isPresent()
                || slot.getPredicateAccessPaths().get().isEmpty(), slotDebugInfo);
    }

    private Pair<PhysicalPlan, List<SlotDescriptor>> collectComplexSlots(String sql) throws Exception {
        NereidsPlanner planner = (NereidsPlanner) executeNereidsSql(sql).planner();
        List<SlotDescriptor> complexSlots = new ArrayList<>();
        PhysicalPlan physicalPlan = planner.getPhysicalPlan();
        for (PlanFragment fragment : planner.getFragments()) {
            List<OlapScanNode> olapScanNodes = fragment.getPlanRoot().collectInCurrentFragment(OlapScanNode.class::isInstance);
            for (OlapScanNode olapScanNode : olapScanNodes) {
                List<SlotDescriptor> slots = olapScanNode.getTupleDesc().getSlots();
                for (SlotDescriptor slot : slots) {
                    Type type = slot.getType();
                    if (type.isComplexType() || type.isVariantType()) {
                        complexSlots.add(slot);
                    }
                }
            }
        }
        return Pair.of(physicalPlan, complexSlots);
    }

    private ColumnAccessPath path(String... path) {
        return ColumnAccessPath.data(ImmutableList.copyOf(path));
    }

    private void withVariantSubPathPruningDisabled(CheckedRunnable runnable) throws Exception {
        String disabledRules = String.join(",",
                connectContext.getSessionVariable().getDisableNereidsRuleNames());
        connectContext.getSessionVariable().setDisableNereidsRules(
                disabledRules.isEmpty()
                        ? "VARIANT_SUB_PATH_PRUNING"
                        : disabledRules + ",VARIANT_SUB_PATH_PRUNING");
        try {
            runnable.run();
        } finally {
            connectContext.getSessionVariable().setDisableNereidsRules(disabledRules);
        }
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }

    private ColumnAccessPath metaPath(String... path) {
        return ColumnAccessPath.meta(ImmutableList.copyOf(path));
    }

    private void assertVariantSubColumnSlots(String sql, List<List<String>> expectedSubColPaths) throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(sql);
        List<SlotDescriptor> slotDescriptors = result.second;

        TreeSet<String> actualSubColPaths = new TreeSet<>();
        for (SlotDescriptor slotDescriptor : slotDescriptors) {
            if (!slotDescriptor.getType().isVariantType()) {
                continue;
            }
            List<String> subColPath = slotDescriptor.getSubColLables();
            if (subColPath == null || subColPath.isEmpty()) {
                continue;
            }
            actualSubColPaths.add(String.join(".", subColPath));
        }

        TreeSet<String> expectedSubColPathSet = new TreeSet<>();
        for (List<String> expected : expectedSubColPaths) {
            expectedSubColPathSet.add(String.join(".", expected));
        }

        Assertions.assertEquals(expectedSubColPathSet, actualSubColPaths);
    }

    private void assertVariantSubColumnSlotCount(String sql, List<String> expectedSubColPath, int expectedCount)
            throws Exception {
        Pair<PhysicalPlan, List<SlotDescriptor>> result = collectComplexSlots(sql);
        List<SlotDescriptor> slotDescriptors = result.second;

        String expected = String.join(".", expectedSubColPath);
        int actualCount = 0;
        for (SlotDescriptor slotDescriptor : slotDescriptors) {
            if (!slotDescriptor.getType().isVariantType()) {
                continue;
            }
            List<String> subColPath = slotDescriptor.getSubColLables();
            if (subColPath == null || subColPath.isEmpty()) {
                continue;
            }
            if (expected.equals(String.join(".", subColPath))) {
                actualCount++;
            }
        }

        Assertions.assertEquals(expectedCount, actualCount);
    }

    /**
     * Verify that synthetic nullability from outer join does NOT cause META NULL paths
     * on physically NOT NULL columns. When a NOT NULL struct sits on the nullable side
     * of a LEFT JOIN, the slot's {@code nullable()} returns true (from outer join
     * semantics), but {@code getOriginalColumn().isAllowNull()} returns false
     * (physical column has no null map). The fix in AccessPathExpressionCollector
     * should suppress the {@code [s, NULL]} META path in this case.
     */
    @Test
    public void testNotNullStructOnOuterJoinNullableSide() throws Exception {
        // driving_tbl LEFT JOIN not_null_struct_tbl:
        //   not_null_struct_tbl.s is NOT NULL in the schema, but after LEFT JOIN the
        //   slot becomes nullable (right side of LEFT JOIN → withNullable(true)).
        //   element_at(s, 'f') IS NULL in WHERE:
        //     - s.nullable() = true   (synthetic, from outer join)
        //     - s.getOriginalColumn().isAllowNull() = false  (physical, no null map)
        //   Expected: [s, f] DATA is present (field is read for IS NULL evaluation),
        //             [s, NULL] META must NOT be present (no physical null map).
        assertAllAccessPathsContain(
                "select driving_tbl.id from driving_tbl"
                        + " left join not_null_struct_tbl"
                        + " on driving_tbl.id = not_null_struct_tbl.id"
                        + " where element_at(not_null_struct_tbl.s, 'f') is null",
                // expect-contain: field is read (DATA path)
                ImmutableList.of(path("s", "f")),
                // expect-NOT-contain: struct-level NULL path must be suppressed
                ImmutableList.of(metaPath("s", "NULL")));
    }

    /**
     * Verifies that a NOT NULL struct field is preserved in the pruned type when a
     * sibling field is accessed via SELECT and the IS NULL check emits struct-level
     * META NULL. Before the fix, the early return at visitElementAt dropped the NOT NULL
     * field's path, causing pruneDataType to remove it from the struct type. The filter
     * expression still referenced element_at(s, 'f') IS NULL and could not be rebuilt.
     */
    @Test
    public void testNullableFieldPreservedWithSiblingProjection() throws Exception {
        // s STRUCT<f:INT, g:INT> NULL  (both fields nullable by default)
        // SELECT element_at(s, 'g')       → [s, g] DATA
        // WHERE  element_at(s, 'f') IS NULL → [s, NULL] META + [s, f, NULL] META
        // Both fields preserved in pruned type.
        assertColumn(
                "select element_at(s, 'g') from nullable_struct_tbl_two_fields"
                        + " where element_at(s, 'f') is null",
                "struct<f:int,g:int>",
                ImmutableList.of(
                        path("s", "g"),
                        metaPath("s", "f", "NULL")),
                ImmutableList.of(
                        metaPath("s", "f", "NULL")));
    }

    /**
     * Tests the NOT NULL struct field branch in visitElementAt line 375-384,
     * complementing {@link #testNotNullStructOnOuterJoinNullableSide()} and
     * {@link #testNullableFieldPreservedWithSiblingProjection()}.
     *
     * <h3>Relationship with other tests</h3>
     * <ul>
     *   <li>{@code testNotNullStructOnOuterJoinNullableSide}: the struct itself is
     *       NOT NULL → no struct null map → [s, NULL] META must be suppressed.</li>
     *   <li>{@code testNullableFieldPreservedWithSiblingProjection}: the struct IS
     *       nullable AND the field IS nullable → [s, NULL] META + [s, f, NULL] META
     *       both emitted, field preserved via the META path.</li>
     *   <li><b>This test</b>: the struct IS nullable BUT the field is NOT NULL →
     *       [s, NULL] META is emitted for the struct null map, but [s, f, NULL]
     *       META is NOT emitted (no field-level null map). The fix must still emit
     *       [s, f] DATA so pruneDataType preserves the field in the struct type —
     *       the filter expression {@code element_at(s, 'f') IS NULL} still
     *       references 'f' and won't be rewritten to {@code s IS NULL}.</li>
     * </ul>
     *
     * <h3>Why manual construction instead of SQL</h3>
     * Doris DDL does not support {@code NOT NULL} on individual struct fields
     * ({@code struct<f:int not null, g:int>} triggers a syntax error). This test
     * therefore constructs the {@link StructType} with a nullable=false field
     * programmatically and calls {@link AccessPathExpressionCollector} directly.
     * Because the {@link SlotReference} lacks an {@code originalColumn},
     * {@code hasPhysicalNullMap} returns false, so [s, NULL] META is suppressed
     * by the slot-level guard — that path is covered by the SQL-based
     * {@code testNullableFieldPreservedWithSiblingProjection}.
     */
    @Test
    public void testNotNullFieldPreservedInAccessPaths() {
        // Scenario from Review 2:
        //   Project(element_at(s, 'g'))
        //     Filter(element_at(s, 'f') IS NULL)
        //       Scan(s STRUCT<f:INT NOT NULL, g:INT> NULL)
        //
        // Before fix: visitElementAt emitted [s, NULL] META then returned null,
        // dropping field 'f'. pruneDataType removed 'f' from the struct type
        // because no path referenced it. The filter still referenced
        // element_at(s, 'f') IS NULL → rebuild failed.
        //
        // After fix: visitElementAt emits [s, NULL] META, then falls through
        // with a fresh DATA context to emit [s, f] DATA, preserving 'f'.

        // s STRUCT<f:INT NOT NULL, g:INT>
        StructType structType = new StructType(ImmutableList.of(
                new StructField("f", IntegerType.INSTANCE, false, ""),  // NOT NULL
                new StructField("g", IntegerType.INSTANCE, true, ""))); // nullable
        SlotReference slot = new SlotReference("s", structType, true);  // struct is nullable

        // SELECT element_at(s, 'g') → collector emits [s, g] DATA
        ElementAt selectG = new ElementAt(slot, new org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral("g"));
        Multimap<Integer, CollectAccessPathResult> paths1 = ArrayListMultimap.create();
        new AccessPathExpressionCollector(
                connectContext.getStatementContext(), paths1, false, false)
                .collect(selectG);

        // WHERE element_at(s, 'f') IS NULL → should emit [s, NULL] META + [s, f] DATA
        ElementAt whereF = new ElementAt(slot, new org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral("f"));
        IsNull isNull = new IsNull(whereF);
        Multimap<Integer, CollectAccessPathResult> paths2 = ArrayListMultimap.create();
        new AccessPathExpressionCollector(
                connectContext.getStatementContext(), paths2, true, false)
                .collect(isNull);

        // Merge results
        TreeSet<CollectAccessPathResult> allPaths = new TreeSet<>(
                Comparator.comparing(CollectAccessPathResult::toString));
        allPaths.addAll(paths1.get(slot.getExprId().asInt()));
        allPaths.addAll(paths2.get(slot.getExprId().asInt()));

        // [s, g] DATA must exist (from SELECT)
        Assertions.assertTrue(allPaths.contains(
                new CollectAccessPathResult(
                        ImmutableList.of("s", "g"), false, ColumnAccessPathType.DATA)),
                "expected [s,g] DATA in: " + allPaths);
        // [s, f] DATA must exist (NOT NULL field preserved — the fix)
        // isPredicate=true because it comes from the WHERE clause.
        Assertions.assertTrue(allPaths.contains(
                new CollectAccessPathResult(
                        ImmutableList.of("s", "f"), true, ColumnAccessPathType.DATA)),
                "expected [s,f] DATA (NOT NULL field preserved) in: " + allPaths);
        // NOTE: [s, NULL] META is not asserted here because the manually constructed
        // SlotReference has no originalColumn, so hasPhysicalNullMap returns false and
        // the META NULL path is suppressed at visitSlotReference. The [s, NULL] META
        // behavior is covered by testNullableFieldPreservedWithSiblingProjection.
        //
        // [s, f, NULL] META must NOT exist (f is NOT NULL, no field-level null map)
        Assertions.assertFalse(allPaths.contains(
                new CollectAccessPathResult(
                        ImmutableList.of("s", "f", "NULL"), true, ColumnAccessPathType.META)),
                "f is NOT NULL, expected NO [s,f,NULL] META in: " + allPaths);
    }
}
