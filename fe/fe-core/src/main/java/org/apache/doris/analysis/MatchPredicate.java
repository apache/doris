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

import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.TableIf;
import org.apache.doris.catalog.TableIf.TableType;
import org.apache.doris.catalog.Type;
import org.apache.doris.nereids.util.SqlLiteralUtils;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TExprOpcode;
import org.apache.doris.thrift.TMatchPredicate;
import org.apache.doris.thrift.TSearchAnalyzer;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.gson.annotations.SerializedName;

import java.util.Collections;
import java.util.Map;
import java.util.Objects;

/**
 * filed MATCH query_str
 */
public class MatchPredicate extends Predicate {

    public enum Operator {
        MATCH_ANY("MATCH_ANY", "match_any", TExprOpcode.MATCH_ANY),
        MATCH_ALL("MATCH_ALL", "match_all", TExprOpcode.MATCH_ALL),
        MATCH_PHRASE("MATCH_PHRASE", "match_phrase", TExprOpcode.MATCH_PHRASE),
        MATCH_PHRASE_PREFIX("MATCH_PHRASE_PREFIX", "match_phrase_prefix", TExprOpcode.MATCH_PHRASE_PREFIX),
        MATCH_REGEXP("MATCH_REGEXP", "match_regexp", TExprOpcode.MATCH_REGEXP),
        MATCH_PHRASE_EDGE("MATCH_PHRASE_EDGE", "match_phrase_edge", TExprOpcode.MATCH_PHRASE_EDGE);

        private final String description;
        private final String name;
        private final TExprOpcode opcode;

        Operator(String description,
                 String name,
                 TExprOpcode opcode) {
            this.description = description;
            this.name = name;
            this.opcode = opcode;
        }

        @Override
        public String toString() {
            return description;
        }

        public String getName() {
            return name;
        }

        public TExprOpcode getOpcode() {
            return opcode;
        }
    }

    @SerializedName("op")
    private Operator op;
    // Fields for thrift serialization (restored from old version)
    private String invertedIndexParser;
    private String invertedIndexParserMode;
    private Map<String, String> invertedIndexCharFilter;
    private boolean invertedIndexParserLowercase = true;
    private String invertedIndexParserStopwords = "";
    private String invertedIndexAnalyzerName = "";
    // Fields for SQL generation
    private String explicitAnalyzer = "";
    private MatchOptions options;
    private TSearchAnalyzer searchAnalyzer;
    // The index the options are bound to, null without options.
    private Long boundIndexId;

    private MatchPredicate() {
        // use for serde only
        invertedIndexParser = InvertedIndexUtil.INVERTED_INDEX_PARSER_UNKNOWN;
        invertedIndexParserMode = InvertedIndexUtil.INVERTED_INDEX_PARSER_FINE_GRANULARITY;
    }

    protected MatchPredicate(MatchPredicate other) {
        super(other);
        op = other.op;
        invertedIndexParser = other.invertedIndexParser;
        invertedIndexParserMode = other.invertedIndexParserMode;
        invertedIndexCharFilter = other.invertedIndexCharFilter;
        invertedIndexParserLowercase = other.invertedIndexParserLowercase;
        invertedIndexParserStopwords = other.invertedIndexParserStopwords;
        invertedIndexAnalyzerName = other.invertedIndexAnalyzerName;
        explicitAnalyzer = other.explicitAnalyzer;
        options = other.options;
        searchAnalyzer = other.searchAnalyzer;
        boundIndexId = other.boundIndexId;
    }

    /**
     * use for Nereids ONLY
     */
    public MatchPredicate(Operator op, Expr e1, Expr e2, Type retType,
            NullableMode nullableMode, Index invertedIndex, boolean nullable) {
        this(op, e1, e2, retType, nullableMode, invertedIndex, nullable, null);
    }

    public MatchPredicate(Operator op, Expr e1, Expr e2, Type retType,
            NullableMode nullableMode, Index invertedIndex, boolean nullable, String analyzer) {
        this(op, e1, e2, retType, nullableMode, invertedIndex, nullable, analyzer, null, null);
    }

    public MatchPredicate(Operator op, Expr e1, Expr e2, Type retType,
            NullableMode nullableMode, Index invertedIndex, boolean nullable, String analyzer,
            MatchOptions options, TSearchAnalyzer searchAnalyzer) {
        super();
        this.options = options;
        this.searchAnalyzer = searchAnalyzer;
        this.boundIndexId = options == null || invertedIndex == null ? null : invertedIndex.getIndexId();
        this.op = op;
        children.add(e1);
        children.add(e2);
        Map<String, String> properties = invertedIndex == null ? Collections.emptyMap() : invertedIndex.getProperties();
        AnalyzerSelector.Selection selection = AnalyzerSelector.select(invertedIndex, analyzer);

        // Set parser and analyzer fields
        this.invertedIndexParser = selection.parser();
        this.invertedIndexAnalyzerName = selection.effectiveAnalyzerName(
                invertedIndex != null, this.invertedIndexParser);

        // Extract additional index properties for thrift serialization
        this.invertedIndexParserMode = InvertedIndexUtil.getInvertedIndexParserMode(properties);
        this.invertedIndexCharFilter = InvertedIndexUtil.getInvertedIndexCharFilter(properties);
        this.invertedIndexParserLowercase = InvertedIndexUtil.getInvertedIndexParserLowercase(properties);
        this.invertedIndexParserStopwords = InvertedIndexUtil.getInvertedIndexParserStopwords(properties);

        if (!Strings.isNullOrEmpty(analyzer)) {
            this.explicitAnalyzer = analyzer.trim();
        }
        fn = new Function(new FunctionName(op.name), Lists.newArrayList(e1.getType(), e2.getType()), retType,
                false, true, nullableMode);
        setNullableFromNereids(nullable);
    }

    @Override
    public Expr clone() {
        return new MatchPredicate(this);
    }

    public MatchOptions getOptions() {
        return options;
    }

    public TSearchAnalyzer getSearchAnalyzer() {
        return searchAnalyzer;
    }

    public Long getBoundIndexId() {
        return boundIndexId;
    }

    public Operator getOp() {
        return this.op;
    }

    @Override
    public boolean equals(Object obj) {
        if (!super.equals(obj)) {
            return false;
        }
        MatchPredicate other = (MatchPredicate) obj;
        return other.op == op
                && Objects.equals(options, other.options)
                && Objects.equals(searchAnalyzer, other.searchAnalyzer)
                && Objects.equals(explicitAnalyzer, other.explicitAnalyzer)
                && Objects.equals(invertedIndexAnalyzerName, other.invertedIndexAnalyzerName)
                && Objects.equals(invertedIndexParser, other.invertedIndexParser);
    }

    @Override
    public String toSqlImpl() {
        return formatMatch(getChild(0).toSql(), getChild(1).toSql());
    }

    @Override
    public String toSqlImpl(boolean disableTableName, boolean needExternalSql, TableType tableType,
            TableIf table) {
        return formatMatch(getChild(0).toSql(disableTableName, needExternalSql, tableType, table),
                getChild(1).toSql(disableTableName, needExternalSql, tableType, table));
    }

    @Override
    protected void toThrift(TExprNode msg) {
        msg.node_type = options == null ? TExprNodeType.MATCH_PRED : TExprNodeType.MATCH_PRED_WITH_OPTIONS;
        msg.setOpcode(op.getOpcode());
        // Use new TMatchPredicate constructor with required fields
        msg.match_predicate = new TMatchPredicate(invertedIndexParser, invertedIndexParserMode);
        msg.match_predicate.setCharFilterMap(invertedIndexCharFilter);
        msg.match_predicate.setParserLowercase(invertedIndexParserLowercase);
        msg.match_predicate.setParserStopwords(invertedIndexParserStopwords);
        msg.match_predicate.setAnalyzerName(invertedIndexAnalyzerName);
        msg.match_predicate.setSearchAnalyzer(searchAnalyzer);
        if (boundIndexId != null) {
            msg.match_predicate.setIndexId(boundIndexId);
        }
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), op, explicitAnalyzer, invertedIndexAnalyzerName, invertedIndexParser,
                options, searchAnalyzer);
    }

    private String formatMatch(String left, String right) {
        if (options != null) {
            return op + "(" + left + ", " + right + ", " + SqlLiteralUtils.quoteStringLiteral(options.toJson()) + ")";
        }
        return left + " " + op + " " + right + InvertedIndexUtil.buildAnalyzerSqlFragment(explicitAnalyzer);
    }
}
