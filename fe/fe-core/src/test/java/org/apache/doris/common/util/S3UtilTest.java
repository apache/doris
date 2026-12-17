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

package org.apache.doris.common.util;

import org.apache.doris.cloud.security.SecurityChecker;
import org.apache.doris.common.Config;
import org.apache.doris.common.UserException;

import org.junit.After;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.MockedStatic;
import org.mockito.Mockito;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.interceptor.ExecutionInterceptor;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.FileSystems;
import java.nio.file.PathMatcher;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.List;

public class S3UtilTest {
    private String originalS3ClientHttpScheme;

    @Before
    public void setUp() {
        originalS3ClientHttpScheme = Config.s3_client_http_scheme;
    }

    @After
    public void tearDown() {
        Config.s3_client_http_scheme = originalS3ClientHttpScheme;
    }

    @Test
    public void testBuildEndpointUrlDefaultsToHttps() {
        Config.s3_client_http_scheme = "https";
        Assert.assertEquals("https://s3.us-east-1.amazonaws.com",
                S3Util.buildEndpointUrl("s3.us-east-1.amazonaws.com"));
    }

    @Test
    public void testBuildEndpointUrlUsesConfiguredHttpScheme() {
        Config.s3_client_http_scheme = "http";
        Assert.assertEquals("http://127.0.0.1:9000",
                S3Util.buildEndpointUrl("127.0.0.1:9000"));
    }

    @Test
    public void testBuildEndpointUrlPreservesExplicitSchemes() {
        Config.s3_client_http_scheme = "https";
        Assert.assertEquals("http://127.0.0.1:9000",
                S3Util.buildEndpointUrl("http://127.0.0.1:9000"));

        Config.s3_client_http_scheme = "http";
        Assert.assertEquals("https://s3.us-east-1.amazonaws.com",
                S3Util.buildEndpointUrl("https://s3.us-east-1.amazonaws.com"));
    }

    @Test
    public void testEndpointProbeUsesConfiguredScheme() throws Exception {
        Config.s3_client_http_scheme = "https";
        SecurityChecker checker = Mockito.mock(SecurityChecker.class);
        try (MockedStatic<SecurityChecker> security = Mockito.mockStatic(SecurityChecker.class)) {
            security.when(SecurityChecker::getInstance).thenReturn(checker);
            // Stop at the request boundary so the test never opens a network connection.
            Mockito.doThrow(new SecurityException("stop probe")).when(checker).startSSRFChecking(Mockito.anyString());

            Assert.assertThrows(UserException.class, () -> S3Util.validateAndTestEndpoint("s3.example.com"));
            Mockito.verify(checker).startSSRFChecking("https://s3.example.com");
        }
    }

    @Test
    public void testBuildS3ClientAppliesDefaultSchemeAtClientCreation() {
        Config.s3_client_http_scheme = "https";
        try (S3Client client = S3Util.buildS3Client(
                "127.0.0.1:9000", "us-east-1", true,
                StaticCredentialsProvider.create(AwsBasicCredentials.create("ak", "sk")))) {
            Assert.assertEquals(URI.create("https://127.0.0.1:9000"),
                    client.serviceClientConfiguration().endpointOverride().get());
        }
    }


    @Test
    public void testBearerTokenClientsApplyConfiguredEndpointScheme() {
        ExecutionInterceptor interceptor = new ExecutionInterceptor() {};
        for (String scheme : Arrays.asList("https", "http")) {
            Config.s3_client_http_scheme = scheme;
            for (String endpoint : Arrays.asList("127.0.0.1:9000", "http://127.0.0.1:9000",
                    "https://127.0.0.1:9000")) {
                URI expected = URI.create(endpoint.contains("://") ? endpoint : scheme + "://" + endpoint);
                try (S3Client client = S3Util.buildBearerTokenS3Client(endpoint, "us-east1", true, interceptor);
                        S3AsyncClient asyncClient = S3Util.buildBearerTokenS3AsyncClient(
                                endpoint, "us-east1", true, interceptor)) {
                    Assert.assertEquals(expected, client.serviceClientConfiguration().endpointOverride().get());
                    Assert.assertEquals(expected, asyncClient.serviceClientConfiguration().endpointOverride().get());
                }
            }
        }
    }

    @Test
    public void testExtendGlobNumberRange_simpleRange() {
        // Test simple range expansion {1..3}
        String input = "file_{1..3}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_reverseRange() {
        // Test reverse range {3..1}, should normalize to {1,2,3}
        String input = "file_{3..1}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_singleNumber() {
        // Test single number range {2..2}
        String input = "file_{2..2}.csv";
        String expected = "file_{2}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_mixedRangeAndValues() {
        // Test mixed range and single values {1..2,3,1..3}
        String input = "file_{1..2,3,1..3}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_multipleRanges() {
        // Test multiple ranges in one path {1..2}_{1..2}
        String input = "file_{1..2}_{1..2}.csv";
        String expected = "file_{1,2}_{1,2}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_largeRange() {
        // Test large range {0..9}
        String input = "file_{0..9}.csv";
        String expected = "file_{0,1,2,3,4,5,6,7,8,9}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_negativeNumbersFiltered() {
        // If start or end is negative, the entire range is skipped
        String input = "file_{-1..2}.csv";
        String expected = "file_{-1..2}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_allNegativeRange() {
        // Test all negative range {-3..-1}, should keep original
        String input = "file_{-3..-1}.csv";
        String expected = "file_{-3..-1}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_mixedWithNegative() {
        // The range -1..2 is skipped, only 1..3 is expanded
        String input = "file_{-1..2,1..3}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_invalidCharacters() {
        // Preserve literal file names alongside numeric ranges.
        String input = "file_{Refrain,1..3}.csv";
        String expected = "file_{Refrain,1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_mixedInvalidAndValid() {
        // Range 3..1 is normalized to 1..3, resulting in {1,2,3}
        String input = "file_{3..1,2,1..2}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_noRange() {
        // Test no range pattern
        String input = "file_123.csv";
        String expected = "file_123.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_noNumericRange() {
        // Test no numeric range {a..z}
        String input = "file_{a..z}.csv";
        String expected = "file_{a..z}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_emptyBraces() {
        // Test empty braces {}
        String input = "file_{}.csv";
        String expected = "file_{}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_singleValue() {
        // Test single value in braces {5}
        String input = "file_{5}.csv";
        String expected = "file_{5}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_multipleValues() {
        // Test multiple single values {1,2,3}
        String input = "file_{1,2,3}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_duplicateRemoval() {
        // Test duplicate removal {1..3,2..4}
        String input = "file_{1..3,2..4}.csv";
        String expected = "file_{1,2,3,4}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_largeNumbers() {
        // Test large numbers {100..103}
        String input = "file_{100..103}.csv";
        String expected = "file_{100,101,102,103}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_zeroPadding() {
        // Test that zero-padding is not preserved (behavior test)
        // The function converts to integers, so "01" becomes "1"
        String input = "file_{01..03}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_complexPath() {
        // Test complex path with multiple patterns
        String input = "s3://bucket/data_{0..9}/file_{1..3}.csv";
        String expected = "s3://bucket/data_{0,1,2,3,4,5,6,7,8,9}/file_{1,2,3}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_noBraces() {
        // Test path without any braces
        String input = "s3://bucket/data.csv";
        String expected = "s3://bucket/data.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_specialCase() {
        // Test special case from PR description {2..4,6}
        String input = "data_{2..4,6}.csv";
        String expected = "data_{2,3,4,6}.csv";
        String result = S3Util.extendGlobNumberRange(input);
        Assert.assertEquals(expected, result);
    }

    @Test
    public void testExtendGlobNumberRange_preservesPaddedValues() {
        for (String pattern : Arrays.asList("base/day/001", "base/day/{001}",
                "base/day/{001,002}", "base/day/{001,1}", "base/day/{2147483648}")) {
            Assert.assertEquals(pattern, S3Util.extendGlobs(pattern));
        }
        Assert.assertEquals("base/day/{001,1,2}",
                S3Util.extendGlobs("base/day/{001,1..2}"));
    }

    @Test
    public void testExtendGlobNumberRange_matchesPaddedFileNames() {
        PathMatcher matcher = FileSystems.getDefault().getPathMatcher(
                "glob:" + S3Util.extendGlobs("base/day/{001,002}"));
        Assert.assertTrue(matcher.matches(Paths.get("base/day/001")));
        Assert.assertTrue(matcher.matches(Paths.get("base/day/002")));
        Assert.assertFalse(matcher.matches(Paths.get("base/day/1")));
        Assert.assertFalse(matcher.matches(Paths.get("base/day/2")));
    }

    @Test
    public void testExtendGlobNumberRange_preservesDistinctHeadPaths() {
        Assert.assertEquals(Arrays.asList("base/day/001", "base/day/1"),
                S3Util.expandBracePatterns(S3Util.extendGlobs("base/day/{001,1,001,1}")));
        Assert.assertEquals(Arrays.asList("base/day/1"),
                S3Util.expandBracePatterns(S3Util.extendGlobs("base/day/{1,1}")));
    }

    @Test
    public void testExtendGlobNumberRange_preservesMixedFileNames() {
        Assert.assertEquals("base/day/{001,abc}", S3Util.extendGlobs("base/day/{001,abc}"));
        Assert.assertEquals("base/day/{abc,1,2}", S3Util.extendGlobs("base/day/{abc,1..2}"));
        Assert.assertEquals(Arrays.asList("base/day/001", "base/day/abc.csv"),
                S3Util.expandBracePatterns(S3Util.extendGlobs("base/day/{001,abc.csv,001,abc.csv}")));
        PathMatcher matcher = FileSystems.getDefault().getPathMatcher(
                "glob:" + S3Util.extendGlobs("base/day/{001,abc.csv}"));
        Assert.assertTrue(matcher.matches(Paths.get("base/day/001")));
        Assert.assertTrue(matcher.matches(Paths.get("base/day/abc.csv")));
    }

    @Test
    public void testExtendGlobNumberRange_preservesLiteralCharacters() {
        for (String pattern : Arrays.asList("base/day/{001,$file}", "base/day/{001,\\file}",
                "base/day/{001, abc }", "base/day/{abc,}", "base/day/{$file}")) {
            Assert.assertEquals(pattern, S3Util.extendGlobs(pattern));
        }
    }

    @Test
    public void testGetLongestPrefix_withGlobPattern() {
        // Test getLongestPrefix with glob patterns
        String input1 = "s3://bucket/path/to/file_{1..3}.csv";
        String expected1 = "s3://bucket/path/to/file_";
        String result1 = S3Util.getLongestPrefix(input1);
        Assert.assertEquals(expected1, result1);

        String input2 = "s3://bucket/path/*/file.csv";
        String expected2 = "s3://bucket/path/";
        String result2 = S3Util.getLongestPrefix(input2);
        Assert.assertEquals(expected2, result2);

        String input3 = "s3://bucket/path/file.csv";
        String expected3 = "s3://bucket/path/file.csv";
        String result3 = S3Util.getLongestPrefix(input3);
        Assert.assertEquals(expected3, result3);
    }

    @Test
    public void testExtendGlobs() {
        // Test extendGlobs method (which currently just calls extendGlobNumberRange)
        String input = "file_{1..3}.csv";
        String expected = "file_{1,2,3}.csv";
        String result = S3Util.extendGlobs(input);
        Assert.assertEquals(expected, result);
    }

    // Tests for isDeterministicPattern

    @Test
    public void testIsDeterministicPattern_simpleFile() {
        // Simple file path without any patterns
        Assert.assertTrue(S3Util.isDeterministicPattern("path/to/file.csv"));
    }

    @Test
    public void testIsDeterministicPattern_withBraces() {
        // Path with brace pattern (deterministic - can be expanded)
        Assert.assertTrue(S3Util.isDeterministicPattern("path/to/file{1,2,3}.csv"));
        Assert.assertTrue(S3Util.isDeterministicPattern("path/to/file{1..3}.csv"));
    }

    @Test
    public void testIsDeterministicPattern_withAsterisk() {
        // Path with asterisk wildcard (not deterministic)
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/*.csv"));
        Assert.assertFalse(S3Util.isDeterministicPattern("path/*/file.csv"));
    }

    @Test
    public void testIsDeterministicPattern_withQuestionMark() {
        // Path with question mark wildcard (not deterministic)
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file?.csv"));
    }

    @Test
    public void testIsDeterministicPattern_withBrackets() {
        // Non-negated bracket patterns are deterministic (can be expanded)
        Assert.assertTrue(S3Util.isDeterministicPattern("path/to/file[0-9].csv"));
        Assert.assertTrue(S3Util.isDeterministicPattern("path/to/file[abc].csv"));
        Assert.assertTrue(S3Util.isDeterministicPattern("path/to/file[a-zA-Z].csv"));
    }

    @Test
    public void testIsDeterministicPattern_withNegatedBrackets() {
        // Negated bracket patterns are NOT deterministic
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file[!abc].csv"));
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file[^0-9].csv"));
    }

    @Test
    public void testIsDeterministicPattern_withMalformedBrackets() {
        // Malformed brackets (no closing ]) are NOT deterministic
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file[abc.csv"));
        // Empty brackets [] are NOT deterministic
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file[].csv"));
    }

    @Test
    public void testIsDeterministicPattern_withEscape() {
        // Path with escape character (not deterministic - complex pattern)
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file\\*.csv"));
    }

    @Test
    public void testIsDeterministicPattern_mixed() {
        // Path with both braces and wildcards
        Assert.assertFalse(S3Util.isDeterministicPattern("path/to/file{1,2}/*.csv"));
    }

    // Tests for expandBracePatterns

    @Test
    public void testExpandBracePatterns_noBraces() {
        // No braces - returns single path
        List<String> result = S3Util.expandBracePatterns("path/to/file.csv");
        Assert.assertEquals(Arrays.asList("path/to/file.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_simpleBrace() {
        // Simple brace expansion
        List<String> result = S3Util.expandBracePatterns("file{1,2,3}.csv");
        Assert.assertEquals(Arrays.asList("file1.csv", "file2.csv", "file3.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_multipleBraces() {
        // Multiple brace expansions
        List<String> result = S3Util.expandBracePatterns("dir{a,b}/file{1,2}.csv");
        Assert.assertEquals(Arrays.asList(
                "dira/file1.csv", "dira/file2.csv",
                "dirb/file1.csv", "dirb/file2.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_emptyBrace() {
        // Empty brace content
        List<String> result = S3Util.expandBracePatterns("file{}.csv");
        Assert.assertEquals(Arrays.asList("file.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_singleValue() {
        // Single value in brace
        List<String> result = S3Util.expandBracePatterns("file{1}.csv");
        Assert.assertEquals(Arrays.asList("file1.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_withPath() {
        // Full path with braces: 2 years × 2 months = 4 paths
        List<String> result = S3Util.expandBracePatterns("data/year{2023,2024}/month{01,02}/file.csv");
        Assert.assertEquals(4, result.size());
        Assert.assertTrue(result.contains("data/year2023/month01/file.csv"));
        Assert.assertTrue(result.contains("data/year2023/month02/file.csv"));
        Assert.assertTrue(result.contains("data/year2024/month01/file.csv"));
        Assert.assertTrue(result.contains("data/year2024/month02/file.csv"));
    }

    @Test
    public void testExpandBracePatterns_extendedRange() {
        // Test with extended range (after extendGlobs processing)
        String expanded = S3Util.extendGlobs("file{1..3}.csv");
        List<String> result = S3Util.expandBracePatterns(expanded);
        Assert.assertEquals(Arrays.asList("file1.csv", "file2.csv", "file3.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_malformedBrace() {
        // Malformed brace pattern (no closing }) - treated as literal
        List<String> result = S3Util.expandBracePatterns("file{1,2.csv");
        Assert.assertEquals(Arrays.asList("file{1,2.csv"), result);
    }

    @Test
    public void testExpandBracePatterns_malformedBraceWithDots() {
        // Malformed range-like pattern (no closing }) - treated as literal
        List<String> result = S3Util.expandBracePatterns("file{1..csv");
        Assert.assertEquals(Arrays.asList("file{1..csv"), result);
    }

    // Tests for expandBracketPatterns

    @Test
    public void testExpandBracketPatterns_noBrackets() {
        // No brackets - returns unchanged
        Assert.assertEquals("path/to/file.csv", S3Util.expandBracketPatterns("path/to/file.csv"));
    }

    @Test
    public void testExpandBracketPatterns_simpleCharList() {
        // [abc] => {a,b,c}
        Assert.assertEquals("file{a,b,c}.csv", S3Util.expandBracketPatterns("file[abc].csv"));
    }

    @Test
    public void testExpandBracketPatterns_charRange() {
        // [0-3] => {0,1,2,3}
        Assert.assertEquals("file{0,1,2,3}.csv", S3Util.expandBracketPatterns("file[0-3].csv"));
    }

    @Test
    public void testExpandBracketPatterns_mixedRangeAndChars() {
        // [a-cX] => {a,b,c,X}
        Assert.assertEquals("file{a,b,c,X}.csv", S3Util.expandBracketPatterns("file[a-cX].csv"));
    }

    @Test
    public void testExpandBracketPatterns_multipleRanges() {
        // [a-c0-2] => {a,b,c,0,1,2}
        Assert.assertEquals("file{a,b,c,0,1,2}.csv", S3Util.expandBracketPatterns("file[a-c0-2].csv"));
    }

    @Test
    public void testExpandBracketPatterns_fullPipeline() {
        // Full pipeline: bracket expansion -> extendGlobs -> brace expansion
        // file[abc].csv => file{a,b,c}.csv => [filea.csv, fileb.csv, filec.csv]
        String bracketExpanded = S3Util.expandBracketPatterns("file[abc].csv");
        String globExpanded = S3Util.extendGlobs(bracketExpanded);
        List<String> result = S3Util.expandBracePatterns(globExpanded);
        Assert.assertEquals(Arrays.asList("filea.csv", "fileb.csv", "filec.csv"), result);
    }

    @Test
    public void testExpandBracketPatterns_withBracesAndBrackets() {
        // Mixed brackets and braces: dir[ab]/file{1,2}.csv
        // => dir{a,b}/file{1,2}.csv => [dira/file1.csv, dira/file2.csv, dirb/file1.csv, dirb/file2.csv]
        String bracketExpanded = S3Util.expandBracketPatterns("dir[ab]/file{1,2}.csv");
        Assert.assertEquals("dir{a,b}/file{1,2}.csv", bracketExpanded);
        List<String> result = S3Util.expandBracePatterns(bracketExpanded);
        Assert.assertEquals(Arrays.asList(
                "dira/file1.csv", "dira/file2.csv",
                "dirb/file1.csv", "dirb/file2.csv"), result);
    }

    @Test
    public void testExpandBracketPatterns_digitRange() {
        // [0-9] => {0,1,2,3,4,5,6,7,8,9}
        String expanded = S3Util.expandBracketPatterns("part[0-9].dat");
        List<String> result = S3Util.expandBracePatterns(expanded);
        Assert.assertEquals(10, result.size());
        Assert.assertTrue(result.contains("part0.dat"));
        Assert.assertTrue(result.contains("part9.dat"));
    }

    @Test
    public void testExpandBracketPatterns_malformedBracket() {
        // Malformed bracket (no closing ]) - [ kept as literal
        Assert.assertEquals("file[abc.csv", S3Util.expandBracketPatterns("file[abc.csv"));
    }

    @Test
    public void testGetGlobListPrefixes_expandsBoundedPatterns() {
        Assert.assertEquals(Arrays.asList(
                        "data/date=2025-03-01/", "data/date=2025-04-01/",
                        "data/date=2025-10-01/", "data/date=2025-11-01/",
                        "data/date=2025-12-01/"),
                S3Util.getGlobListPrefixes("data/date=2025-{0[3-4],1[0-2]}-01/*"));
    }

    @Test
    public void testGetGlobListPrefixes_fallsBackForWildcardBraceArm() {
        Assert.assertEquals(Arrays.asList("data/"),
                S3Util.getGlobListPrefixes("data/{foo*,bar*}/part.parquet"));
    }

    @Test
    public void testGetGlobListPrefixes_fallsBackForSurrogateCharacterClass() {
        String emoji = new String(Character.toChars(0x1F600));
        Assert.assertEquals(Arrays.asList("data/"),
                S3Util.getGlobListPrefixes("data/[" + emoji + "]/part.parquet"));
    }

    @Test
    public void testGetGlobListPrefixes_usesUtf8BinaryOrder() {
        String emoji = new String(Character.toChars(0x1F600));
        String privateUse = new String(Character.toChars(0xE000));
        Assert.assertEquals(Arrays.asList("data/" + privateUse + "/", "data/" + emoji + "/"),
                S3Util.getGlobListPrefixes("data/{" + emoji + "," + privateUse + "}/*"));
    }
}
