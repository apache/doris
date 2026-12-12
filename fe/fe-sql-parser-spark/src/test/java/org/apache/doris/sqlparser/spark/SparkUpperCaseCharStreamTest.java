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

package org.apache.doris.sqlparser.spark;

import org.antlr.v4.runtime.CharStream;
import org.antlr.v4.runtime.CharStreams;
import org.antlr.v4.runtime.IntStream;
import org.antlr.v4.runtime.misc.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

/** Verifies BMP fast-path and surrogate fallback equivalence for {@link SparkUpperCaseCharStream}. */
public class SparkUpperCaseCharStreamTest {
    private static final String DESERET_SMALL_LONG_I = new String(Character.toChars(0x10428));
    private static final String UNPAIRED_HIGH_SURROGATE = Character.toString((char) 0xD801);

    @Test
    public void matchesReferenceAcrossBmpAndSurrogateInputs() {
        List<String> inputs = Arrays.asList(
                "",
                "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_$",
                "éÉıſß中",
                "a" + DESERET_SMALL_LONG_I + "Z",
                "unpaired" + UNPAIRED_HIGH_SURROGATE,
                "select 'MiXeD 中文😀' -- comment\nfrom `Table`");

        for (String input : inputs) {
            CharStream actual = SparkUpperCaseCharStream.fromString(input);
            CharStream reference = new ReferenceUpperCaseCharStream(CharStreams.fromString(input));
            assertEquivalentStream(input, actual, reference);
        }
    }

    @Test
    public void parsesSparkQueryWithBmpAndEmojiLiterals() {
        SparkParser.SingleStatementContext bmp = SparkSqlParser.parse("sElEcT '中文MiXeD', MyCol fRoM db.tbl");
        Assertions.assertEquals("sElEcT'中文MiXeD',MyColfRoMdb.tbl<EOF>", bmp.getText());

        SparkParser.SingleStatementContext emoji = SparkSqlParser.parse("sElEcT 'hi😀', MyCol fRoM db.tbl");
        Assertions.assertEquals("sElEcT'hi😀',MyColfRoMdb.tbl<EOF>", emoji.getText());
    }

    private static void assertEquivalentStream(String input, CharStream actual, CharStream reference) {
        Assertions.assertEquals(reference.size(), actual.size());
        Assertions.assertEquals(reference.getSourceName(), actual.getSourceName());
        for (int start = 0; start <= reference.size(); start++) {
            for (int end : new int[] {start - 1, start, reference.size() - 1, reference.size() + 2}) {
                Assertions.assertEquals(reference.getText(Interval.of(start, end)),
                        actual.getText(Interval.of(start, end)),
                        "input=" + input + ", interval=" + start + ".." + end);
            }
        }

        for (int position = 0; position <= reference.size(); position++) {
            reference.seek(position);
            actual.seek(position);
            Assertions.assertEquals(reference.index(), actual.index());
            for (int offset = -reference.size() - 2; offset <= reference.size() + 2; offset++) {
                Assertions.assertEquals(reference.LA(offset), actual.LA(offset),
                        "input=" + input + ", position=" + actual.index() + ", offset=" + offset);
            }
            Assertions.assertEquals(reference.mark(), actual.mark());
            reference.release(-1);
            actual.release(-1);
        }

        reference.seek(0);
        actual.seek(0);
        while (reference.LA(1) != IntStream.EOF) {
            Assertions.assertEquals(reference.LA(1), actual.LA(1));
            reference.consume();
            actual.consume();
        }
        Assertions.assertEquals(reference.index(), actual.index());
        Assertions.assertEquals(IntStream.EOF, actual.LA(1));
        Assertions.assertThrows(IllegalStateException.class, reference::consume);
        Assertions.assertThrows(IllegalStateException.class, actual::consume);
    }

    private static final class ReferenceUpperCaseCharStream implements CharStream {
        private final CharStream stream;

        ReferenceUpperCaseCharStream(CharStream stream) {
            this.stream = stream;
        }

        @Override
        public String getText(Interval interval) {
            return stream.getText(interval);
        }

        @Override
        public void consume() {
            stream.consume();
        }

        @Override
        public int LA(int i) {
            int la = stream.LA(i);
            if (la == 0 || la == IntStream.EOF) {
                return la;
            }
            return Character.toUpperCase(la);
        }

        @Override
        public int mark() {
            return stream.mark();
        }

        @Override
        public void release(int marker) {
            stream.release(marker);
        }

        @Override
        public int index() {
            return stream.index();
        }

        @Override
        public void seek(int index) {
            stream.seek(index);
        }

        @Override
        public int size() {
            return stream.size();
        }

        @Override
        public String getSourceName() {
            return stream.getSourceName();
        }
    }
}
