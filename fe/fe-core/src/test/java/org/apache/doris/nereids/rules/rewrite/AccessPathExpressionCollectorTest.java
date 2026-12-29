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

import org.apache.doris.analysis.ColumnAccessPathType;
import org.apache.doris.nereids.rules.rewrite.AccessPathExpressionCollector.CollectAccessPathResult;
import org.apache.doris.nereids.rules.rewrite.NestedColumnPruning.DataTypeAccessTree;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ElementAt;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.LargeIntLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Multimap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

public class AccessPathExpressionCollectorTest {

    @Test
    public void unnormalizedOrdinalRetainsPhysicalPositions() {
        StructType type = new StructType(List.of(new StructField("a", IntegerType.INSTANCE, true, ""),
                new StructField("b", IntegerType.INSTANCE, true, ""),
                new StructField("c", IntegerType.INSTANCE, true, "")));
        SlotReference slot = new SlotReference("s", type);
        for (boolean logical : List.of(false, true)) {
            Multimap<Integer, CollectAccessPathResult> paths = ArrayListMultimap.create();
            AccessPathExpressionCollector collector = new AccessPathExpressionCollector(null, paths, true, false,
                    logical);
            collector.collect(new ElementAt(slot, new IntegerLiteral(2)));
            collector.collect(new ElementAt(slot, new StringLiteral("c")));
            List<CollectAccessPathResult> results = new ArrayList<>(paths.get(slot.getExprId().asInt()));
            Assertions.assertEquals(logical ? List.of("s", "b") : List.of("s"), results.get(0).getPath());
            Assertions.assertEquals(List.of("s", "c"), results.get(1).getPath());
        }
    }

    @Test
    public void testWideOrdinalDoesNotPruneToWrappedField() {
        StructType type = new StructType(List.of(new StructField("a", IntegerType.INSTANCE, true, "")));
        SlotReference slot = new SlotReference("s", type);
        // Direct collection reaches the rule that SQL type analysis would reject first.
        // An invalid ordinal must retain the root path instead of selecting field a.
        for (String value : List.of("1", "4294967297", "-18446744073709551615")) {
            Multimap<Integer, CollectAccessPathResult> paths = ArrayListMultimap.create();
            new AccessPathExpressionCollector(null, paths, false, false).collect(
                    new ElementAt(slot, new LargeIntLiteral(new BigInteger(value))));
            List<CollectAccessPathResult> results = new ArrayList<>(paths.get(slot.getExprId().asInt()));
            Assertions.assertEquals(1, results.size());
            Assertions.assertEquals(value.equals("1") ? List.of("s", "a") : List.of("s"),
                    results.get(0).getPath());
        }
    }

    @Test
    public void testStructAccessPathUsesRootLocale() {
        Locale originalLocale = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            StructType structType = new StructType(ImmutableList.of(
                    new StructField("I", IntegerType.INSTANCE, true, ""),
                    new StructField("ı", StringType.INSTANCE, true, "")));
            SlotReference slot = new SlotReference("I", structType);
            Multimap<Integer, CollectAccessPathResult> accessPaths = ArrayListMultimap.create();
            AccessPathExpressionCollector collector =
                    new AccessPathExpressionCollector(null, accessPaths, false, false);

            collector.collect(new ElementAt(slot, new StringLiteral("I")));

            List<CollectAccessPathResult> results = new ArrayList<>(
                    accessPaths.get(slot.getExprId().asInt()));
            Assertions.assertEquals(1, results.size());
            Assertions.assertEquals(ImmutableList.of("i", "i"), results.get(0).getPath());

            DataTypeAccessTree tree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.DATA);
            tree.setAccessByPath(results.get(0).getPath(), 0, ColumnAccessPathType.DATA);
            StructType prunedType = (StructType) tree.pruneDataType().orElseThrow();
            Assertions.assertEquals(1, prunedType.getFields().size());
            Assertions.assertEquals("i", prunedType.getFields().get(0).getName());
            Assertions.assertEquals(IntegerType.INSTANCE, prunedType.getFields().get(0).getDataType());
        } finally {
            Locale.setDefault(originalLocale);
        }
    }

    @Test
    public void testCastStructAccessPathKeepsRootKeyIdentity() {
        StructType originType = new StructType(ImmutableList.of(
                new StructField("first", IntegerType.INSTANCE, true, ""),
                new StructField("second", StringType.INSTANCE, true, "")));
        StructType castType = new StructType(ImmutableList.of(
                new StructField("I", IntegerType.INSTANCE, true, ""),
                new StructField("ı", StringType.INSTANCE, true, "")));
        SlotReference slot = new SlotReference("s", originType);
        Multimap<Integer, CollectAccessPathResult> accessPaths = ArrayListMultimap.create();
        AccessPathExpressionCollector collector =
                new AccessPathExpressionCollector(null, accessPaths, false, false);

        collector.collect(new ElementAt(new Cast(slot, castType), new StringLiteral("ı")));

        List<CollectAccessPathResult> results = new ArrayList<>(
                accessPaths.get(slot.getExprId().asInt()));
        Assertions.assertEquals(1, results.size());
        Assertions.assertEquals(ImmutableList.of("s", "second"), results.get(0).getPath());

        DataTypeAccessTree tree = DataTypeAccessTree.ofRoot(slot, ColumnAccessPathType.DATA);
        tree.setAccessByPath(results.get(0).getPath(), 0, ColumnAccessPathType.DATA);
        StructType prunedType = (StructType) tree.pruneDataType().orElseThrow();
        Assertions.assertEquals(1, prunedType.getFields().size());
        Assertions.assertEquals("second", prunedType.getFields().get(0).getName());
        Assertions.assertEquals(StringType.INSTANCE, prunedType.getFields().get(0).getDataType());
    }
}
