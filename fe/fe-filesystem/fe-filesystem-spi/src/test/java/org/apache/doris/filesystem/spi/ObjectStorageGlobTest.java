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

package org.apache.doris.filesystem.spi;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;

class ObjectStorageGlobTest {

    @Test
    void expandGlobKeys_preservesCompleteAlternativesAndPaddedRanges() {
        Assertions.assertEquals(List.of("dir/1.csv", "dir/10.csv"),
                ObjectStorageGlob.expandGlobKeys("dir/{1,10}.csv", 2));
        Assertions.assertEquals(List.of("dir/01.csv", "dir/02.csv", "dir/03.csv"),
                ObjectStorageGlob.expandGlobKeys("dir/{01..03}.csv", 3));
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys("dir/{01..03}.csv", 2));
    }

    @Test
    void expandGlobKeys_usesIndependentCallerLimit() {
        String pattern = "dir/{1..300}.csv";
        List<String> keys = ObjectStorageGlob.expandGlobKeys(pattern, 300);

        Assertions.assertEquals(300, keys.size());
        Assertions.assertEquals("dir/1.csv", keys.get(0));
        Assertions.assertEquals("dir/300.csv", keys.get(299));
        Assertions.assertEquals(List.of("dir/"), ObjectStorageGlob.expandedGlobListPrefixes(pattern));
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys(pattern, 299));
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys("dir/file.csv", 0));
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys("dir/file.csv", -1));
    }

    @Test
    void expandGlobKeys_rejectsSurrogateCrossingCharacterRanges() {
        String beforeSurrogates = Character.toString(0xD7FF);
        String afterSurrogates = Character.toString(0xE000);
        String afterSurrogates1 = Character.toString(0xE001);
        String afterSurrogates2 = Character.toString(0xE002);
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys(
                "dir/file[" + beforeSurrogates + "-" + afterSurrogates + "].csv", 2100));
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys(
                "dir/file[" + afterSurrogates + "-" + beforeSurrogates + "].csv", 2100));
        Assertions.assertEquals(
                List.of("dir/file" + afterSurrogates + ".csv",
                        "dir/file" + afterSurrogates1 + ".csv",
                        "dir/file" + afterSurrogates2 + ".csv"),
                ObjectStorageGlob.expandGlobKeys(
                        "dir/file[" + afterSurrogates + "-" + afterSurrogates2 + "].csv", 10));
    }

    @Test
    void expandGlobKeys_rejectsCharacterClassIntersection() {
        for (String pattern : List.of("dir/file[&&-+].csv", "dir/{data,data[&&-+]}", "dir/file[ab&&bc].csv")) {
            Assertions.assertNull(ObjectStorageGlob.expandGlobKeys(pattern, 100), pattern);
        }
        Assertions.assertEquals(List.of("dir/file"),
                ObjectStorageGlob.expandedGlobListPrefixes("dir/file[&&-+].csv"));
        Assertions.assertEquals(List.of("dir/"),
                ObjectStorageGlob.expandedGlobListPrefixes("dir/{data,data[&&-+]}"));
    }

    @Test
    void expandGlobKeys_checksCombinedProductBudgetBeforeMaterializingRanges() {
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys("{1..1000000}/{1..1000000}.csv", 1_000_000));
        Assertions.assertEquals(6, ObjectStorageGlob.expandGlobKeys("{1..2}/{1..3}.csv", 6).size());
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys("{1..2}/{1..3}.csv", 5));
    }

    @Test
    void expandGlobKeys_expandsNumericRangesBeyondLongMax() {
        String pattern = "dir/file{18446744073709551614..18446744073709551615}.csv";
        Assertions.assertEquals(
                List.of("dir/file18446744073709551614.csv", "dir/file18446744073709551615.csv"),
                ObjectStorageGlob.expandGlobKeys(pattern, 100));
        Assertions.assertEquals(pattern, ObjectStorageGlob.expandNumericRanges(pattern));
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(pattern));
        Assertions.assertTrue(matcher.matcher("dir/file18446744073709551614.csv").matches());
        Assertions.assertTrue(matcher.matcher("dir/file18446744073709551615.csv").matches());
        Assertions.assertEquals(
                List.of("dir/file018446744073709551615.csv", "dir/file018446744073709551614.csv"),
                ObjectStorageGlob.expandGlobKeys("dir/file{018446744073709551615..018446744073709551614}.csv", 2));
        Assertions.assertNull(ObjectStorageGlob.expandGlobKeys("dir/file{0..18446744073709551615}.csv", 100));
    }

    @Test
    void expandGlobKeys_treatsLiteralBraceArmsWithRangeLikeTextAsLiterals() {
        Assertions.assertEquals(
                List.of("dir/snapshot-2024..2025.csv", "dir/current.csv"),
                ObjectStorageGlob.expandGlobKeys("dir/{snapshot-2024..2025,current}.csv", 10));
        Assertions.assertEquals(
                List.of("dir/-1..1.csv"),
                ObjectStorageGlob.expandGlobKeys("dir/{-1..1}.csv", 10));
        Assertions.assertEquals(
                List.of("dir/"),
                ObjectStorageGlob.expandedGlobListPrefixes("dir/{snapshot-2024..2025,current}/*"));
    }

    @Test
    void expandedGlobListPrefixes_fallsBackToStaticPrefixWhenProductExceedsBudget() {
        String slashOverflow = ObjectStorageGlob.expandNumericRanges("{/a,a}{1..129}.csv");
        Assertions.assertEquals(List.of(""),
                ObjectStorageGlob.expandedGlobListPrefixes(slashOverflow));

        String dirOverflow = ObjectStorageGlob.expandNumericRanges("dir/{001..256}/{a,b}.csv");
        Assertions.assertEquals(List.of("dir/"),
                ObjectStorageGlob.expandedGlobListPrefixes(dirOverflow));

        String beyondLongRange = ObjectStorageGlob.expandNumericRanges(
                "dir/file{18446744073709552000..18446744073709552255}.csv");
        Assertions.assertEquals(List.of("dir/file"),
                ObjectStorageGlob.expandedGlobListPrefixes(beyondLongRange));
    }

    @Test
    void expandNumericRanges_preservesZeroPadding() {
        Assertions.assertEquals("date=2025-{01,02,03}-01/",
                ObjectStorageGlob.expandNumericRanges("date=2025-{01..03}-01/"));
    }

    @Test
    void expandNumericRanges_preservesPaddedMinimumLong() {
        for (String range : List.of("-09223372036854775808..-09223372036854775807",
                "-09223372036854775807..-09223372036854775808")) {
            String glob = "data_{" + range + ",x}.csv";
            String expanded = ObjectStorageGlob.expandNumericRanges(glob);
            Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(expanded));
            Pattern fallback = Pattern.compile(ObjectStorageGlob.globToRegex(glob));
            for (String key : List.of("data_-09223372036854775808.csv", "data_-09223372036854775807.csv",
                    "data_x.csv")) {
                Assertions.assertTrue(matcher.matcher(key).matches(), key);
                Assertions.assertTrue(fallback.matcher(key).matches(), key);
                Assertions.assertTrue(ObjectStorageGlob.expandedGlobListPrefixes(expanded).contains(key), key);
            }
            Assertions.assertFalse(matcher.matcher("data_-9223372036854775808.csv").matches());
            Assertions.assertFalse(matcher.matcher("data_-09223372036854775806.csv").matches());
        }
    }

    @Test
    void expandedGlobListPrefixes_fallsBackForEscapedCharacterClassRanges() {
        for (String characterClass : List.of("[\\a-z]", "[a-\\c]", "[\\a-\\c]")) {
            String glob = "data/" + characterClass + "/*/file.csv";
            Assertions.assertEquals(List.of("data/"), ObjectStorageGlob.expandedGlobListPrefixes(glob));
            Assertions.assertTrue(Pattern.matches(ObjectStorageGlob.globToRegex(glob), "data/b/sub/file.csv"));
            Assertions.assertEquals(List.of("data/"),
                    ObjectStorageGlob.expandedGlobListPrefixes("data/{fixed," + characterClass + "}/*"));
        }
    }

    @Test
    void expandedGlobListPrefixes_usesProviderOrder() {
        String fullwidth = Character.toString(0xFF21);
        String emoji = Character.toString(0x1F600);
        String glob = "data/{" + fullwidth + "," + emoji + "}/file.csv";
        Assertions.assertEquals(List.of("data/" + fullwidth + "/file.csv", "data/" + emoji + "/file.csv"),
                ObjectStorageGlob.expandedGlobListPrefixes(glob));
        Assertions.assertEquals(List.of("data/" + emoji + "/file.csv", "data/" + fullwidth + "/file.csv"),
                ObjectStorageGlob.expandedGlobListPrefixes(glob, Comparator.naturalOrder()));
        Assertions.assertEquals(List.of(""),
                ObjectStorageGlob.expandedGlobListPrefixes("*", Comparator.naturalOrder()));
    }

    @Test
    void expandNumericRanges_skipsOversizedRanges() {
        String pattern = "date={1..10000000}/*";

        Assertions.assertEquals(pattern, ObjectStorageGlob.expandNumericRanges(pattern));
    }

    @Test
    void expandNumericRanges_skipsMixedOversizedRanges() {
        String pattern = "date={x,0..9223372036854775807}/*";

        Assertions.assertEquals(pattern, ObjectStorageGlob.expandNumericRanges(pattern));
    }

    @Test
    void expandNumericRanges_preservesLiteralSpacesInMixedBraceArms() {
        Assertions.assertEquals("data/{ x,1,2}/*.csv",
                ObjectStorageGlob.expandNumericRanges("data/{ x,1..2}/*.csv"));
    }

    @Test
    void expandedGlobListPrefixes_fallsBackForUnexpandedNumericRanges() {
        Assertions.assertEquals(List.of("date="),
                ObjectStorageGlob.expandedGlobListPrefixes("date={1..10000000}/*"));
    }

    @Test
    void compareUtf8Binary_matchesObjectStoreOrderForNonBmpKeys() {
        String privateUseKey = "data/" + Character.toString(0xE000) + "/file.csv";
        String emojiKey = "data/" + Character.toString(0x1F600) + "/file.csv";

        Assertions.assertTrue(privateUseKey.compareTo(emojiKey) > 0);
        Assertions.assertTrue(ObjectStorageGlob.compareUtf8Binary(privateUseKey, emojiKey) < 0);
    }

    @Test
    void globToRegex_preservesOversizedNumericRangeSemantics() {
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex("date={1..10000000}/*"));

        Assertions.assertTrue(matcher.matcher("date=123/file.csv").matches());
        Assertions.assertTrue(matcher.matcher("date=10000000/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=0/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=10000001/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=0001/file.csv").matches());
    }

    @Test
    void globToRegex_preservesLiteralSpacesInMixedBraceArms() {
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(
                ObjectStorageGlob.expandNumericRanges("data/{ x,1..2}/*.csv")));

        Assertions.assertTrue(matcher.matcher("data/ x/file.csv").matches());
        Assertions.assertTrue(matcher.matcher("data/1/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("data/x/file.csv").matches());
    }

    @Test
    void globToRegex_preservesMixedOversizedNumericRangeSemantics() {
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(
                "date={x,0..9223372036854775807}/*"));

        Assertions.assertTrue(matcher.matcher("date=x/file.csv").matches());
        Assertions.assertTrue(matcher.matcher("date=9223372036854775807/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=-1/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=9223372036854775808/file.csv").matches());
    }

    @Test
    void globToRegex_preservesOversizedZeroPaddedNumericRangeSemantics() {
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex("date={0001..1000}/*"));

        Assertions.assertTrue(matcher.matcher("date=0001/file.csv").matches());
        Assertions.assertTrue(matcher.matcher("date=0999/file.csv").matches());
        Assertions.assertTrue(matcher.matcher("date=1000/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=999/file.csv").matches());
        Assertions.assertFalse(matcher.matcher("date=1001/file.csv").matches());
    }

    @Test
    void expandNumericRanges_preservesEscapesAndCharacterClasses() {
        Assertions.assertEquals("data_\\{1..3\\}.csv",
                ObjectStorageGlob.expandNumericRanges("data_\\{1..3\\}.csv"));
        Assertions.assertEquals("[{1..3}]/{1,2}",
                ObjectStorageGlob.expandNumericRanges("[{1..3}]/{1..2}"));
        Assertions.assertEquals("{1,2,a\\,b,\\{literal\\},[{},]}",
                ObjectStorageGlob.expandNumericRanges("{1..2,a\\,b,\\{literal\\},[{},]}"));
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(
                ObjectStorageGlob.expandNumericRanges("data_{1..2,a\\,b,\\{literal\\},[{},]}.csv")));
        for (String name : List.of("1", "2", "a,b", "{literal}", "{", "}", ",")) {
            Assertions.assertTrue(matcher.matcher("data_" + name + ".csv").matches(), name);
        }
        Assertions.assertFalse(matcher.matcher("data_3.csv").matches());
    }

    @Test
    void expandedGlobListPrefixes_preservesBraceArmsUntilSuffixIsAppended() {
        Assertions.assertEquals(List.of("data_1.csv", "data_101.csv"),
                ObjectStorageGlob.expandedGlobListPrefixes("data_{1,101}.csv"));
        Assertions.assertEquals(List.of("a101suffix", "a1suffix", "bsuffix"),
                ObjectStorageGlob.expandedGlobListPrefixes("{a{1,101},b}suffix"));
        Assertions.assertEquals(List.of("asuffix", "suffix"),
                ObjectStorageGlob.expandedGlobListPrefixes("{,a}suffix"));
    }

    @Test
    void globToRegex_preservesNestedRangeAlternatives() {
        String glob = "data_{a{01..02},b{3..10000000},plain}.csv";
        String expanded = ObjectStorageGlob.expandNumericRanges(glob);
        Assertions.assertEquals(List.of("data_"), ObjectStorageGlob.expandedGlobListPrefixes(expanded));
        Pattern matcher = Pattern.compile(ObjectStorageGlob.globToRegex(expanded));
        for (String name : List.of("a01", "a02", "b3", "b10000000", "plain")) {
            Assertions.assertTrue(matcher.matcher("data_" + name + ".csv").matches(), name);
        }
        for (String name : List.of("a1", "a03", "b2", "b10000001", "a01,b3,plain")) {
            Assertions.assertFalse(matcher.matcher("data_" + name + ".csv").matches(), name);
        }
    }

}
