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

import org.apache.doris.analysis.IndexDef.IndexType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.Index;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.DdlException;
import org.apache.doris.indexpolicy.IndexPolicy;
import org.apache.doris.indexpolicy.IndexPolicyMgr;
import org.apache.doris.indexpolicy.IndexPolicyTypeEnum;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.glue.translator.ExpressionTranslator;
import org.apache.doris.nereids.glue.translator.PlanTranslatorContext;
import org.apache.doris.nereids.trees.expressions.Match;
import org.apache.doris.nereids.trees.expressions.MatchAny;
import org.apache.doris.nereids.trees.expressions.SearchExpression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SearchDslParser;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SearchDslParser.QsPlan;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.thrift.TExprNode;
import org.apache.doris.thrift.TExprNodeType;
import org.apache.doris.thrift.TSearchAnalyzer;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Optional;

class AnalyzerOptionsTest {
    private static final String QUERY = "{\"search_analyzer\":\"standard\"}";
    private static final String BOTH = "{\"index_analyzer\":\"english\",\"search_analyzer\":\"standard\"}";

    @Test
    void strictTypesAndDuplicateKeys() {
        for (String json : ImmutableList.of("{}", "[]", "null", "{\"search_analyzer\":null}",
                "{\"index_analyzer\":false}", "{\"search_analyzer\":1}", "{\"index_analyzer\":\" \"}",
                "{\"search_analyzer\":\"standard\",\"search_analyzer\":\"basic\"}",
                "{\"index_analyzers\":{\"name\":\"english\"}}", QUERY + " {}")) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> MatchOptions.parse(json), json);
        }
        for (String json : ImmutableList.of("{\"index_analyzer\":\"english\"}", "{\"search_analyzer\":null}",
                "{\"search_analyzer\":\" \"}", "{\"search_analyzer\":false}", "{\"index_analyzers\":null}",
                "{\"index_analyzers\":{}}", "{\"index_analyzers\":{\"name\":[\"english\"]}}",
                "{\"index_analyzers\":{\"name\":\"standard\",\"name\":\"basic\"}}",
                "{\"index_analyzers\":{\"name\":\"standard\",\"NAME\":\"basic\"}}",
                "{\"index_analyzers\":{\"name\":\"standard\",\"other\":\"basic\"}}",
                "{\"index_analyzers\":{\"*\":\"english\"}}", "{\"index_analyzers\":{\"name\":1}}",
                "{\"search_analyzer\":\"standard\",\"search_analyzer\":\"english\"}", QUERY + " {}")) {
            Assertions.assertThrows(IllegalArgumentException.class,
                    () -> SearchDslParser.parseDsl("name:app", json), json);
        }
    }

    @Test
    void indexAnalyzerFieldsUseTheSameComparisonThroughout() {
        // Dotless i compares equal to i under CASE_INSENSITIVE_ORDER but stays distinct when lowercased.
        String dsl = "title:app";
        String options = "{\"index_analyzers\":{\"tıtle\":\"standard\"}}";
        QsPlan plan = SearchDslParser.parseDsl(dsl, options);
        Assertions.assertEquals("standard", plan.getIndexAnalyzer("TITLE"));
        Assertions.assertTrue(plan.requiresAnalyzerBinding("title"));
        Assertions.assertEquals(plan, QsPlan.fromJson(plan.toJson()));
        QsPlan ascii = SearchDslParser.parseDsl(dsl, options.replace('ı', 'i'));
        Assertions.assertEquals(ascii, plan);
        Assertions.assertEquals(ascii.hashCode(), plan.hashCode());
        // Binding rewrites the field to the column's spelling but keeps the index_analyzers key.
        QsPlan bound = SearchDslParser.parseDsl("Title:app", options.replace("tıtle", "TITLE"));
        bound.getRoot().setField("title");
        bound.getFieldBindings().get(0).setFieldName("title");
        QsPlan restored = QsPlan.fromJson(bound.toJson());
        Assertions.assertEquals(bound, restored);
        Assertions.assertEquals(bound.hashCode(), restored.hashCode());
        Assertions.assertThrows(IllegalArgumentException.class, () -> SearchDslParser.parseDsl(dsl,
                "{\"index_analyzers\":{\"tıtle\":\"unknown\",\"title\":\"standard\"}}"));
    }

    @Test
    void legacyOptionsKeepTheirExistingParserBehavior() {
        String duplicate = "{\"default_operator\":\"and\",\"default_operator\":\"or\"";
        QsPlan plan = SearchDslParser.parseDsl("name:app", duplicate + "}");
        Assertions.assertFalse(plan.hasAnalyzerOptions());
        Assertions.assertEquals("or", plan.getDefaultOperator());
        Assertions.assertThrows(IllegalArgumentException.class, () -> SearchDslParser.parseDsl("name:app",
                duplicate + ",\"search_analyzer\":\"standard\"}"));
    }

    @Test
    void bindOnlyAnalyzedLeavesAfterFieldExpansion() {
        for (String dsl : ImmutableList.of("name:EXACT(app)", "name:app*", "name:app OR title:\"an app\"",
                "NESTED(data, msg:hello)", "")) {
            Assertions.assertThrows(IllegalArgumentException.class, () -> SearchDslParser.parseDsl(dsl, QUERY), dsl);
        }
        Assertions.assertThrows(IllegalArgumentException.class, () -> SearchDslParser.parseDsl(
                "name:app AND brand:EXACT(X)", "{\"index_analyzers\":{\"brand\":\"standard\"}}"));
        QsPlan mixed = SearchDslParser.parseDsl("name:ANY(app) AND brand:EXACT(X) OR title:mob*", QUERY);
        Assertions.assertTrue(mixed.requiresAnalyzerBinding("NAME"));
        Assertions.assertFalse(mixed.requiresAnalyzerBinding("brand"));
        Assertions.assertFalse(mixed.requiresAnalyzerBinding("title"));
        QsPlan expanded = SearchDslParser.parseDsl("app AND mobile",
                "{\"mode\":\"standard\",\"fields\":[\"name\",\"title\"],\"type\":\"cross_fields\","
                        + "\"index_analyzers\":{\"Name\":\"english\"},\"search_analyzer\":\"standard\"}");
        Assertions.assertTrue(expanded.requiresAnalyzerBinding("title"));
        Assertions.assertEquals("english", expanded.getIndexAnalyzer("NAME"));
        Assertions.assertEquals(expanded, QsPlan.fromJson(expanded.toJson()));
        QsPlan partial = SearchDslParser.parseDsl("name:app OR title:ALL(mobile)",
                "{\"index_analyzers\":{\"name\":\"english\"}}");
        Assertions.assertTrue(partial.requiresAnalyzerBinding("name"));
        Assertions.assertFalse(partial.requiresAnalyzerBinding("title"));
    }

    @Test
    void pinPolicyAndReferencedComponents() throws DdlException {
        IndexPolicyMgr policies = new IndexPolicyMgr();
        policies.replayCreateIndexPolicy(new IndexPolicy(11, "edge_tok", IndexPolicyTypeEnum.TOKENIZER,
                ImmutableMap.of("type", "edge_ngram", "min_gram", "1", "max_gram", "10")));
        policies.replayCreateIndexPolicy(new IndexPolicy(12, "edge", IndexPolicyTypeEnum.ANALYZER,
                ImmutableMap.of("tokenizer", "edge_tok", "token_filter", "lowercase, ")));
        policies.replayCreateIndexPolicy(new IndexPolicy(13, "norm", IndexPolicyTypeEnum.NORMALIZER,
                ImmutableMap.of("token_filter", "lowercase")));
        TSearchAnalyzer binding = policies.bindSearchAnalyzer("EDGE");
        Assertions.assertEquals("edge", binding.getName());
        Assertions.assertEquals(12, binding.getPolicyId());
        Assertions.assertEquals(ImmutableMap.of("edge_tok", 11L, "lowercase", 0L), binding.getComponentIds());
        TSearchAnalyzer builtin = policies.bindSearchAnalyzer("STANDARD");
        Assertions.assertEquals("standard", builtin.getName());
        Assertions.assertFalse(builtin.isSetPolicyId());
        for (String name : ImmutableList.of("none", "missing", "edge_tok", "norm", "lowercase")) {
            Assertions.assertThrows(DdlException.class, () -> policies.bindSearchAnalyzer(name), name);
        }
    }

    @Test
    void distinguishIndexSelectionFromQueryAnalysisThroughTranslation() {
        Column column = new Column("name", Type.STRING);
        OlapTable table = new OlapTable();
        Index english = index(1, "english");
        Index standard = index(2, "standard");
        Index raw = index(3, "none");
        Index normalized = new Index(4, "normalized", ImmutableList.of("name"), IndexType.INVERTED,
                ImmutableMap.of("normalizer", "lowercase"), "");
        SlotReference slot = SlotReference.fromColumn(StatementScopeIdGenerator.newExprId(), table, column,
                ImmutableList.of());
        PlanTranslatorContext context = new PlanTranslatorContext();
        DescriptorTable descriptors = context.getDescTable();
        SlotDescriptor descriptor = descriptors.addSlotDescriptor(descriptors.createTupleDescriptor());
        descriptor.setColumn(column);
        context.addExprIdSlotRefPair(slot.getExprId(), new SlotRef(descriptor));
        StringLiteral query = new StringLiteral("app");
        MatchAny implicit = new MatchAny(ImmutableList.of(slot, query), MatchOptions.parse(QUERY));
        table.setIndexes(ImmutableList.of(raw, normalized));
        Assertions.assertThrows(AnalysisException.class, () -> ExpressionTranslator.translate(implicit, context));
        table.setIndexes(ImmutableList.of(raw, normalized, english));
        TExprNode sole = thrift(ExpressionTranslator.translate(implicit, context));
        Assertions.assertEquals("english", sole.getMatchPredicate().getParserType());
        Assertions.assertEquals("standard", sole.getMatchPredicate().getSearchAnalyzer().getName());
        MatchAny selected = new MatchAny(ImmutableList.of(slot, query), MatchOptions.parse(BOTH));
        table.setIndexes(ImmutableList.of(raw, standard, english, index(5, "english")));
        TExprNode first = thrift(ExpressionTranslator.translate(implicit, context));
        Assertions.assertEquals(standard.getIndexId(), first.getMatchPredicate().getIndexId());
        AnalysisException ambiguous = Assertions.assertThrows(AnalysisException.class,
                () -> ExpressionTranslator.translate(selected, context));
        Assertions.assertTrue(ambiguous.getMessage().contains("unique analyzer"), ambiguous.getMessage());
        table.setIndexes(ImmutableList.of(english, standard, raw));
        Match rebuilt = selected.withChildren(ImmutableList.of(slot, query));
        Assertions.assertEquals(selected, rebuilt);
        Assertions.assertTrue(rebuilt.toSql().contains("search_analyzer"));
        MatchAny legacy = new MatchAny(slot, query, "english");
        Assertions.assertNotEquals(legacy, selected);
        Expr translated = ExpressionTranslator.translate(rebuilt, context);
        TExprNode match = thrift(translated.clone());
        Assertions.assertEquals(TExprNodeType.MATCH_PRED_WITH_OPTIONS, match.getNodeType());
        Assertions.assertEquals("english", match.getMatchPredicate().getParserType());
        Assertions.assertEquals("standard", match.getMatchPredicate().getSearchAnalyzer().getName());
        Assertions.assertEquals(english.getIndexId(), match.getMatchPredicate().getIndexId());
        Assertions.assertTrue(context.getStatementContext().requiresSearchAnalyzer());
        TExprNode old = thrift(ExpressionTranslator.translate(legacy, context));
        Assertions.assertEquals(TExprNodeType.MATCH_PRED, old.getNodeType());
        Assertions.assertFalse(old.getMatchPredicate().isSetSearchAnalyzer());
        Assertions.assertFalse(old.getMatchPredicate().isSetIndexId());

        String dsl = "name:app";
        String options = "{\"index_analyzers\":{\"name\":\"english\"},\"search_analyzer\":\"standard\"}";
        SearchExpression search = new SearchExpression(dsl, Optional.of(options),
                SearchDslParser.parseDsl(dsl, options), ImmutableList.of(slot));
        Expr result = ExpressionTranslator.translate(search.withChildren(ImmutableList.of(slot)), context);
        TExprNode node = thrift(result.clone());
        Assertions.assertEquals(TExprNodeType.SEARCH_EXPR_WITH_ANALYZERS, node.getNodeType());
        Assertions.assertEquals(descriptor.getId().asInt(), node.getSearchParam().getFieldBindings().get(0)
                .getSlotIndex());
        Assertions.assertEquals("english", node.getSearchParam().getFieldBindings().get(0)
                .getIndexProperties().get("parser"));
        Assertions.assertEquals(english.getIndexId(), node.getSearchParam().getFieldBindings().get(0).getIndexId());
        Assertions.assertEquals("standard", node.getSearchParam().getSearchAnalyzer().getName());
        String indexOnly = "{\"index_analyzers\":{\"name\":\"english\"}}";
        SearchExpression other = new SearchExpression(dsl, Optional.of(indexOnly),
                SearchDslParser.parseDsl(dsl, indexOnly), ImmutableList.of(slot));
        Assertions.assertNotEquals(search, other);
        SearchExpression plain = new SearchExpression(dsl, Optional.empty(),
                SearchDslParser.parseDsl(dsl, (String) null), ImmutableList.of(slot));
        Assertions.assertFalse(thrift(ExpressionTranslator.translate(plain, context)).getSearchParam()
                .getFieldBindings().get(0).isSetIndexId());
        Assertions.assertNotEquals(result, ExpressionTranslator.translate(other, context));
    }

    // An index keeps the column spelling of its own definition.
    private static Index index(long id, String parser) {
        return new Index(id, "idx_" + parser, ImmutableList.of("NAME"), IndexType.INVERTED,
                ImmutableMap.of("parser", parser), "");
    }

    private static TExprNode thrift(Expr expression) {
        TExprNode node = new TExprNode();
        expression.toThrift(node);
        return node;
    }
}
