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

package org.apache.doris.nereids.trees.expressions.functions.executable;

import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.ExpressionEvaluator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Decode;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Encode;
import org.apache.doris.nereids.trees.expressions.functions.scalar.LtrimIn;
import org.apache.doris.nereids.trees.expressions.functions.scalar.RtrimIn;
import org.apache.doris.nereids.trees.expressions.functions.scalar.TrimIn;
import org.apache.doris.nereids.trees.expressions.functions.scalar.UrlDecode;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.DoubleLiteral;
import org.apache.doris.nereids.trees.expressions.literal.FloatLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarBinaryLiteral;
import org.apache.doris.nereids.trees.expressions.literal.VarcharLiteral;
import org.apache.doris.nereids.types.ArrayType;

import com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

class StringArithmeticTest {

    @Test
    void testSplitByStringEmptySource() {
        StringLiteral empty = new StringLiteral("");
        ArrayType expectedType = ArrayType.of(empty.getDataType());

        ArrayLiteral nonEmptyDelimiter =
                (ArrayLiteral) StringArithmetic.splitByString(empty, new StringLiteral(","));
        Assertions.assertEquals(ImmutableList.of(empty), nonEmptyDelimiter.getValue());
        Assertions.assertEquals(expectedType, nonEmptyDelimiter.getDataType());

        ArrayLiteral emptyDelimiter =
                (ArrayLiteral) StringArithmetic.splitByString(empty, new StringLiteral(""));
        Assertions.assertTrue(emptyDelimiter.getValue().isEmpty());
        Assertions.assertEquals(expectedType, emptyDelimiter.getDataType());

        VarcharLiteral varchar = new VarcharLiteral("", 10);
        ArrayLiteral varcharResult =
                (ArrayLiteral) StringArithmetic.splitByString(varchar, new StringLiteral(","));
        Assertions.assertEquals(ImmutableList.of(varchar), varcharResult.getValue());
        Assertions.assertEquals(varchar.getDataType(), varcharResult.getValue().get(0).getDataType());
        Assertions.assertEquals(ArrayType.of(varchar.getDataType()), varcharResult.getDataType());
    }

    @Test
    void testSubstringIndexMinimumCount() {
        // One character without a separator is enough. INT_MIN must select the full string.
        IntegerLiteral minimum = new IntegerLiteral(Integer.MIN_VALUE);
        Assertions.assertEquals(new StringLiteral("a"),
                StringArithmetic.substringIndex(new StringLiteral("a"), new StringLiteral(","), minimum));
    }

    @Test
    void testFieldMatchesFloatNaN() {
        IntegerLiteral result = (IntegerLiteral) StringArithmetic.fieldFloat(new FloatLiteral(Float.NaN),
                new FloatLiteral(Float.NaN));

        Assertions.assertEquals(1, result.getValue());
    }

    @Test
    void testFieldMatchesDoubleNaN() {
        IntegerLiteral result = (IntegerLiteral) StringArithmetic.fieldDouble(new DoubleLiteral(Double.NaN),
                new DoubleLiteral(Double.NaN));

        Assertions.assertEquals(1, result.getValue());
    }

    @Test
    void testFieldMatchesFloatSignedZero() {
        IntegerLiteral positiveZero = (IntegerLiteral) StringArithmetic.fieldFloat(new FloatLiteral(0.0f),
                new FloatLiteral(-0.0f));
        IntegerLiteral negativeZero = (IntegerLiteral) StringArithmetic.fieldFloat(new FloatLiteral(-0.0f),
                new FloatLiteral(0.0f));

        Assertions.assertEquals(1, positiveZero.getValue());
        Assertions.assertEquals(1, negativeZero.getValue());
    }

    @Test
    void testFieldMatchesDoubleSignedZero() {
        IntegerLiteral positiveZero = (IntegerLiteral) StringArithmetic.fieldDouble(new DoubleLiteral(0.0),
                new DoubleLiteral(-0.0));
        IntegerLiteral negativeZero = (IntegerLiteral) StringArithmetic.fieldDouble(new DoubleLiteral(-0.0),
                new DoubleLiteral(0.0));

        Assertions.assertEquals(1, positiveZero.getValue());
        Assertions.assertEquals(1, negativeZero.getValue());
    }

    @Test
    void testFieldComparesTimestampNsNanoseconds() {
        IntegerLiteral result = (IntegerLiteral) StringArithmetic.fieldTimeStampNs(
                new TimeStampNsLiteral("1970-01-01 00:00:00.000000002"),
                new TimeStampNsLiteral("1970-01-01 00:00:00.000000001"),
                new TimeStampNsLiteral("1970-01-01 00:00:00.000000002"));

        Assertions.assertEquals(2, result.getValue());
    }

    @Test
    void testTrimInMatchesWholeCodePoints() {
        ExpressionEvaluator evaluator = ExpressionEvaluator.INSTANCE;
        Assertions.assertEquals(new StringLiteral("😀x"),
                evaluator.eval(new LtrimIn(new StringLiteral("😁😀x"), new StringLiteral("😁"))));
        Assertions.assertEquals(new StringLiteral("x🨀"),
                evaluator.eval(new RtrimIn(new StringLiteral("x🨀😀"), new StringLiteral("😀"))));
        Assertions.assertEquals(new StringLiteral("😀"),
                evaluator.eval(new TrimIn(new StringLiteral("😁😀𐈀"), new StringLiteral("😁𐈀"))));
    }

    @Test
    void testUrlDecodeDoesNotFoldInvalidPercentEscapes() {
        for (String value : new String[] {"%４１", "%+1", "%1g", "%"}) {
            UrlDecode urlDecode = new UrlDecode(new StringLiteral(value));
            Assertions.assertSame(urlDecode, ExpressionEvaluator.INSTANCE.eval(urlDecode), value);
        }
    }

    @Test
    void testUrlDecodeDoesNotFoldInvalidUtf8() {
        String[] invalidUtf8Values = {"%80", "%C0%AF", "%E0%80%80", "%ED%A0%80", "%FF"};
        for (String value : invalidUtf8Values) {
            UrlDecode urlDecode = new UrlDecode(new StringLiteral(value));
            Assertions.assertSame(urlDecode, ExpressionEvaluator.INSTANCE.eval(urlDecode), value);
        }
    }

    @Test
    void testUrlDecodeStillFoldsValidUtf8() {
        assertUrlDecodeValue("%E4%B8%AD+text", "中 text");
        assertUrlDecodeValue("%EF%BF%BD", "�");
        assertUrlDecodeValue("中+%f0%9F%98%80%2B", "中 😀+");
    }

    @Test
    void testEncodeFoldsSupportedCharsets() {
        assertEncodeValue("A", "US-ASCII", new byte[] {0x41});
        assertEncodeValue("é", "ISO-8859-1", new byte[] {(byte) 0xE9});
        assertEncodeValue("中", "UTF-8", new byte[] {(byte) 0xE4, (byte) 0xB8, (byte) 0xAD});
        assertEncodeValue("中", "UTF-16BE", new byte[] {0x4E, 0x2D});
        assertEncodeValue("中", "UTF-16LE", new byte[] {0x2D, 0x4E});
        assertEncodeValue("中", "utf-16", new byte[] {(byte) 0xFE, (byte) 0xFF, 0x4E, 0x2D});
        assertEncodeValue("😀", "UTF-16BE", new byte[] {(byte) 0xD8, 0x3D, (byte) 0xDE, 0x00});
        assertEncodeValue("", "UTF-16", new byte[] {});
    }

    @Test
    void testDecodeFoldsSupportedCharsets() {
        assertDecodeValue(new byte[] {0x41}, "US-ASCII", "A");
        assertDecodeValue(new byte[] {(byte) 0xE9}, "ISO-8859-1", "é");
        assertDecodeValue(new byte[] {(byte) 0xE4, (byte) 0xB8, (byte) 0xAD}, "UTF-8", "中");
        assertDecodeValue(new byte[] {0x4E, 0x2D}, "UTF-16BE", "中");
        assertDecodeValue(new byte[] {0x2D, 0x4E}, "UTF-16LE", "中");
        assertDecodeValue(new byte[] {(byte) 0xFE, (byte) 0xFF, 0x4E, 0x2D}, "UTF-16", "中");
        assertDecodeValue(new byte[] {(byte) 0xFF, (byte) 0xFE, 0x2D, 0x4E}, "utf-16", "中");
        assertDecodeValue(new byte[] {0x4E, 0x2D}, "UTF-16", "中");
        assertDecodeValue(new byte[] {(byte) 0xFE, (byte) 0xFF}, "UTF-16", "");
        assertDecodeValue(new byte[] {(byte) 0xD8, 0x3D, (byte) 0xDE, 0x00}, "UTF-16BE", "😀");
        assertDecodeValue(new byte[] {}, "UTF-16", "");
    }

    @Test
    void testInvalidCharacterConversionDoesNotFold() {
        Encode unmappable = new Encode(new StringLiteral("中"), new StringLiteral("US-ASCII"));
        Decode malformed = new Decode(new VarBinaryLiteral(new byte[] {(byte) 0xE4, (byte) 0xB8}),
                new StringLiteral("UTF-8"));
        Encode unsupported = new Encode(new StringLiteral("text"), new StringLiteral("GBK"));

        Assertions.assertSame(unmappable, ExpressionEvaluator.INSTANCE.eval(unmappable));
        Assertions.assertSame(malformed, ExpressionEvaluator.INSTANCE.eval(malformed));
        Assertions.assertSame(unsupported, ExpressionEvaluator.INSTANCE.eval(unsupported));
    }

    @Test
    void testUnicodeCaseFoldedCharacterSetDoesNotFold() {
        String unicodeCaseFoldedCharset = "U\u017F-ASCII"; // U+017F LATIN SMALL LETTER LONG S
        Encode encode = new Encode(new StringLiteral("A"), new StringLiteral(unicodeCaseFoldedCharset));
        Decode decode = new Decode(new VarBinaryLiteral(new byte[] {0x41}),
                new StringLiteral(unicodeCaseFoldedCharset));

        Assertions.assertSame(encode, ExpressionEvaluator.INSTANCE.eval(encode));
        Assertions.assertSame(decode, ExpressionEvaluator.INSTANCE.eval(decode));
    }

    private void assertUrlDecodeValue(String encoded, String expected) {
        Expression result = ExpressionEvaluator.INSTANCE.eval(new UrlDecode(new StringLiteral(encoded)));
        Assertions.assertEquals(expected, ((StringLikeLiteral) result).getValue());
    }

    private void assertEncodeValue(String value, String characterSet, byte[] expected) {
        Expression result = ExpressionEvaluator.INSTANCE.eval(
                new Encode(new StringLiteral(value), new StringLiteral(characterSet)));
        Assertions.assertArrayEquals(expected, (byte[]) ((VarBinaryLiteral) result).getValue());
    }

    private void assertDecodeValue(byte[] value, String characterSet, String expected) {
        Expression result = ExpressionEvaluator.INSTANCE.eval(
                new Decode(new VarBinaryLiteral(value), new StringLiteral(characterSet)));
        Assertions.assertEquals(expected, ((StringLikeLiteral) result).getValue());
    }

    @Test
    void testParseUrlQueryStopsAtFragment() {
        // The only '?' is inside the fragment, so the url has no query component.
        assertParseUrlQueryIsNull("http://h/p#f?k=v");
        assertParseUrlQueryIsNull("http://h/p#f/?#k=v");
        // The query component starts at the first '?' and ends before the fragment.
        assertParseUrlQuery("http://h/p?k=1#f&k=2", "k=1");
        assertParseUrlQuery("http://h/p?a=1&k=2", "a=1&k=2");
    }

    @Test
    void testExtractUrlParameterStopsAtFragment() {
        // The only '?' is inside the fragment, so the url has no parameters.
        assertExtractUrlParameter("http://h/p#f?k=v", "k", "");
        // The parameters end before the fragment.
        assertExtractUrlParameter("http://h/p?k=1#f&k=2", "k", "1");
        assertExtractUrlParameter("http://h/p?k1=aa&k2=bb#f", "k2", "bb");
    }

    @Test
    void testParseUrlStopsAtTheAuthority() {
        // A ':' in the path is not a port separator, and an '@' in the path is not a
        // userinfo separator.
        assertParseUrl("http://example.com/a:b", "HOST", "example.com");
        assertParseUrlIsNull("http://example.com/a:b", "PORT");
        assertParseUrl("http://example.com/a:b", "AUTHORITY", "example.com");
        assertParseUrl("http://example.com/a@b:c", "HOST", "example.com");
        assertParseUrlIsNull("http://example.com/a@b:c", "USERINFO");
        // A ':' in the query or the fragment is not a port separator either.
        assertParseUrlIsNull("http://example.com/p?r=http:8080", "PORT");
        assertParseUrl("http://example.com#f:1", "HOST", "example.com");
        assertParseUrlIsNull("http://example.com#f:1", "PORT");
        assertParseUrl("http://example.com?x=1", "AUTHORITY", "example.com");
        assertParseUrl("http://[2001:db8::1]:8080/a?x=1#r", "HOST", "[2001:db8::1]");
        assertParseUrl("http://[2001:db8::1]:8080/a?x=1#r", "PORT", "8080");
        assertParseUrl("http://h/p#frag?x=1", "PATH", "/p");
        assertParseUrlIsNull("http://h/p#frag?x=1", "QUERY");
        // FILE includes a query even when the URL has no path, while PATH remains empty.
        assertParseUrl("http://h?k=/v#frag", "FILE", "?k=/v");
        assertParseUrl("http://h?k=/v#frag", "PATH", "");
        // A real port and a real userinfo are still returned.
        assertParseUrl("http://user:pass@example.com:80/a:b", "HOST", "example.com");
        assertParseUrl("http://user:pass@example.com:80/a:b", "PORT", "80");
        assertParseUrl("http://user:pass@example.com:80/a:b", "USERINFO", "user:pass");
        assertParseUrl("http://user:pass@example.com:80/a:b", "AUTHORITY",
                "user:pass@example.com:80");
    }

    private void assertParseUrl(String url, String part, String expected) {
        Expression result = StringArithmetic.parseurl(
                new StringLiteral(url), new StringLiteral(part));
        Assertions.assertEquals(expected, ((StringLikeLiteral) result).getValue());
    }

    private void assertParseUrlIsNull(String url, String part) {
        Expression result = StringArithmetic.parseurl(
                new StringLiteral(url), new StringLiteral(part));
        Assertions.assertTrue(result instanceof NullLiteral, url + " " + part);
    }

    private void assertParseUrlQuery(String url, String expected) {
        Expression result = StringArithmetic.parseurl(
                new StringLiteral(url), new StringLiteral("QUERY"));
        Assertions.assertEquals(expected, ((StringLikeLiteral) result).getValue());
    }

    private void assertParseUrlQueryIsNull(String url) {
        Expression result = StringArithmetic.parseurl(
                new StringLiteral(url), new StringLiteral("QUERY"));
        Assertions.assertTrue(result instanceof NullLiteral, url);
    }

    private void assertExtractUrlParameter(String url, String parameter, String expected) {
        Expression result = StringArithmetic.extractUrlParameter(
                new StringLiteral(url), new StringLiteral(parameter));
        Assertions.assertEquals(expected, ((StringLikeLiteral) result).getValue());
    }
}
