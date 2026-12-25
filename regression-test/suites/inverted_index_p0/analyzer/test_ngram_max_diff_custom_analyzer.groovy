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

suite("test_ngram_max_diff_custom_analyzer", "p0") {
    def defaultLimitTokenizer = "test_ngram_default_limit_tokenizer"
    def runId = UUID.randomUUID().toString().replace("-", "")
    def ngramTokenizer = "test_ngram_1_8_tokenizer_${runId}"
    def ngramAnalyzer = "test_ngram_1_8_analyzer_${runId}"
    def cleanup = {
        sql "DROP INVERTED INDEX ANALYZER IF EXISTS ${ngramAnalyzer}"
        sql "DROP INVERTED INDEX TOKENIZER IF EXISTS ${ngramTokenizer}"
    }
    onFail { cleanup() }

    try_sql "DROP INVERTED INDEX TOKENIZER IF EXISTS ${defaultLimitTokenizer}"

    test {
        sql """
            CREATE INVERTED INDEX TOKENIZER ${defaultLimitTokenizer}
            PROPERTIES (
                "type" = "ngram",
                "min_gram" = "1",
                "max_gram" = "8"
            )
        """
        exception "less than or equal to: [ 1 ]"
    }

    sql """
        CREATE INVERTED INDEX TOKENIZER ${ngramTokenizer}
        PROPERTIES (
            "type" = "ngram",
            "min_gram" = "1",
            "max_gram" = "8",
            "max_ngram_diff" = "7"
        )
    """
    sql """
        CREATE INVERTED INDEX ANALYZER ${ngramAnalyzer}
        PROPERTIES ("tokenizer" = "${ngramTokenizer}")
    """

    waitAnalyzerReady(ngramAnalyzer)

    qt_ngram_tokens """SELECT /*+ SET_VAR(enable_fold_constant_by_be=false, enable_sql_cache=false) */
        TOKENIZE('abcdefgh', '"analyzer"="${ngramAnalyzer}"')"""
    cleanup()
}
