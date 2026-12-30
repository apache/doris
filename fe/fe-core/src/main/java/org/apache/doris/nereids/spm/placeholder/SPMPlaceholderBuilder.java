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

package org.apache.doris.nereids.spm.placeholder;

import org.apache.doris.nereids.analyzer.UnboundAlias;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.analyzer.UnboundOneRowRelation;
import org.apache.doris.nereids.analyzer.UnboundSlot;
import org.apache.doris.nereids.properties.OrderKey;
import org.apache.doris.nereids.spm.SPMContextFunctions;
import org.apache.doris.nereids.spm.SPMPayloads;
import org.apache.doris.nereids.spm.SPMPlanTreeSupport;
import org.apache.doris.nereids.spm.matcher.SPMTypeAdmission;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ComparisonPredicate;
import org.apache.doris.nereids.trees.expressions.DereferenceExpression;
import org.apache.doris.nereids.trees.expressions.Exists;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.InSubquery;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.functions.Function;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateNamedStruct;
import org.apache.doris.nereids.trees.expressions.functions.scalar.CreateStruct;
import org.apache.doris.nereids.trees.expressions.literal.ArrayLiteral;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalAggregate;
import org.apache.doris.nereids.trees.plans.logical.LogicalHaving;
import org.apache.doris.nereids.trees.plans.logical.LogicalLimit;
import org.apache.doris.nereids.trees.plans.logical.LogicalOneRowRelation;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.trees.plans.logical.LogicalSelectHint;
import org.apache.doris.nereids.trees.plans.logical.LogicalSink;
import org.apache.doris.nereids.trees.plans.logical.LogicalSort;

import com.google.common.collect.ImmutableList;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Parameterizes eligible literals with single-value or IN-list markers. One builder retains marker records and
 * allocates ids across bind and plan trees. Reuse requires the same value, parent signature, child position, query
 * block, projection item, expression-root ordinal and occurrence path. GROUP BY mirrors can deliberately reuse a
 * transformed expression to preserve analyzer equality.
 *
 * Syntax-bearing literals such as named struct field names are kept concrete. Every single-value marker retains its
 * original literal, including untyped NULL and containers with NULL elements; analysis handles type coercion.
 */
public class SPMPlaceholderBuilder extends ExpressionVisitor<Expression, Expression>
        implements SPMPlanTreeSupport.ExprTransform {

    // These aliases lower to JsonbExtract.extractAs with a semantic result cast.
    // The path is a runtime string and cannot change that cast's target type.
    private static final Set<String> TYPED_JSON_EXTRACTORS = Set.of(
            "jsonb_extract_int", "json_extract_int", "get_json_int",
            "jsonb_extract_bigint", "json_extract_bigint", "get_json_bigint",
            "jsonb_extract_largeint", "json_extract_largeint",
            "jsonb_extract_double", "json_extract_double", "get_json_double",
            "jsonb_extract_bool", "json_extract_bool",
            "jsonb_extract_string", "json_extract_string", "json_extract_no_quotes", "get_json_string");

    // A placeholder here can change the type of a sibling NULL during capture. Preserve the
    // scale for DECIMAL functions and the format selecting DATE or DATETIME precision for STR_TO_DATE.
    private static final Set<String> FIXED_RETURN_TYPE_SECOND_ARGUMENT = Set.of(
            "round", "truncate", "ceil", "ceiling", "floor", "dround", "dceil", "dfloor", "round_bankers",
            "str_to_date");

    // Only final, unconsumed ARRAY projections may vary a NULL next to a column or expression.
    private final Set<Expression> independentArrays = Collections.newSetFromMap(new IdentityHashMap<>());

    /** Auto-increment placeholder id counter (starts at 1). */
    private long nextId = 1;

    private final Map<PlaceholderKey, Expression> placeholderIndex = new HashMap<>();
    private final Map<Expression, String> parentSignatures = new IdentityHashMap<>();
    private final Set<Expression> independentScalarParents =
            Collections.newSetFromMap(new IdentityHashMap<>());

    /**
     * Optional GROUP BY mirror lookup, installed by SPMPlanTreeSupport.TreeTransformer for
     * one clause window (see setGroupByMirrorLookup): maps an expression's
     * pre-parameterization text to the ALREADY-transformed GROUP BY expression that must
     * be reused - also for NESTED subexpressions (e.g. the substr(...) inside
     * "HAVING substr(...) = 'x'"), because the analyzer resolves such a clause
     * expression-wise and demands literal expression equality with the GROUP BY under
     * ONLY_FULL_GROUP_BY. Null outside the window.
     */
    private java.util.function.Function<String, Expression> groupByMirrorLookup;

    /**
     * DFS stack of child positions: the top is the index of the expression currently
     * being visited inside its direct parent (empty = parent-less root). Two literals
     * under the same parent (e.g. the operands of "1 + 1") are different positions and
     * must never reuse one placeholder id.
     */
    private final Deque<Integer> childIndexStack = new ArrayDeque<>();

    /**
     * Query-block identity: incremented when entering a nested query block (the plan of
     * a subquery expression). Two literals in DIFFERENT blocks never share a placeholder
     * id even when value / parent / position coincide: in
     * SELECT * FROM t WHERE a=1 AND EXISTS (SELECT 1 FROM u WHERE a=1) the two a=1
     * literals used to reuse one id, and a user query with outer a=2 / inner a=3 was
     * rejected (one id must resolve to ONE value), so the baseline could never hit.
     * The counter restarts per tree (see startNewTree): bind and plan trees traverse the
     * same structure in the same order, so corresponding blocks keep corresponding
     * numbers and the cross-tree id alignment is preserved.
     */
    private long nextBlockId = 1;
    private long currentBlockId = 0;

    /**
     * Enclosing query-block ids (see enterQueryBlock): a nested block's id is
     * restored on exit, so SIBLING derived tables / CTE bodies get distinct ids while the
     * enclosing block numbering resumes - the same discipline the subquery-expression
     * blocks already followed.
     */
    private final Deque<Long> blockIdStack = new ArrayDeque<>();

    /**
     * Projection ITEM positions of the SELECT-list slots currently being visited (see
     * enterProjectionItem(int)): SELECT 1 AS x, 1 AS y must give its two
     * literals different placeholder ids although value, parent structure and child
     * position coincide (see PlaceholderKey).
     */
    private final Deque<Integer> projectItemStack = new ArrayDeque<>();

    /**
     * Ordinal of the expression ROOT currently being transformed, counted per query block in
     * walk order (see beginExpressionRoot): two equal literals in DIFFERENT roots of one
     * block (the ON clauses of two joins, two conjuncts of one filter,...) used to share one
     * placeholder id although they are independent slots - a query that varies them
     * separately (1/1 -> 2/3) was then rejected by recordPlaceholderValue and the saved
     * baseline could never be used. The counting restarts
     * per tree run AND per block, so the bind and plan trees of one baseline traverse the
     * same structure in the same order and corresponding roots keep corresponding ordinals.
     */
    private long nextRootOrdinal = 0;
    private long currentRootOrdinal = -1;

    /** Marker-id sets of grouping expressions that need the capture-time column proof. */
    private final Set<Set<Long>> groupingColumnTargets = new HashSet<>();

    /** The enclosing block's root-ordinal counter, restored by exitQueryBlock. */
    private final Deque<Long> rootOrdinalStack = new ArrayDeque<>();

    /** The enclosing root's ordinal, restored by exitQueryBlock (see enterQueryBlock). */
    private final Deque<Long> currentRootOrdinalStack = new ArrayDeque<>();

    /** Installs / clears the GROUP BY mirror lookup window (null = disabled). */
    @Override
    public void setGroupByMirrorLookup(java.util.function.Function<String, Expression> lookup) {
        this.groupByMirrorLookup = lookup;
    }

    /** Returns the marker sets that the grouping-column proof must preserve. */
    public Set<Set<Long>> getGroupingColumnTargets() {
        return Set.copyOf(groupingColumnTargets);
    }

    /** Records targets across both bind and plan trees before optimization can erase their provenance. */
    @Override
    public void noteParameterizedGroupingTarget(Expression target) {
        groupingColumnTargets.add(Set.copyOf(SPMPlanTreeSupport.collectPlaceholderIds(target)));
    }

    /** Starts one expression ROOT of the current block (see nextRootOrdinal). */
    private void beginExpressionRoot() {
        currentRootOrdinal = nextRootOrdinal++;
    }

    /** Restarts the per-tree query-block numbering (a tree's root block is 0). */
    public void startNewTree() {
        nextBlockId = 1;
        currentBlockId = 0;
        blockIdStack.clear();
        projectItemStack.clear();
        // one tree = one root-ordinal run: corresponding roots of the bind tree and the
        // (separately parsed) plan tree keep corresponding ordinals
        nextRootOrdinal = 0;
        currentRootOrdinal = -1;
        rootOrdinalStack.clear();
        currentRootOrdinalStack.clear();
        independentScalarParents.clear();
        independentArrays.clear();
    }

    /** Identify final outputs which are not consumed by sorting/grouping or another operator. */
    public void startNewTree(LogicalPlan plan) {
        startNewTree();
        Plan root = plan;
        List<OrderKey> order = new ArrayList<>();
        while (root instanceof LogicalSink || root instanceof LogicalLimit || root instanceof LogicalSelectHint
                || root instanceof LogicalSort) {
            if (root instanceof LogicalSort) {
                order.addAll(((LogicalSort<?>) root).getOrderKeys());
            }
            root = root.child(0);
        }
        List<NamedExpression> projects;
        if (root instanceof UnboundOneRowRelation) {
            projects = ((UnboundOneRowRelation) root).getProjects();
        } else if (root instanceof LogicalOneRowRelation) {
            projects = ((LogicalOneRowRelation) root).getProjects();
        } else if (root instanceof LogicalProject && !((LogicalProject<?>) root).isDistinct()
                && !root.child(0).anyMatch(node -> node instanceof LogicalAggregate || node instanceof LogicalHaving)) {
            projects = ((LogicalProject<?>) root).getProjects();
        } else {
            return;
        }
        for (int i = 0; i < projects.size(); i++) {
            NamedExpression item = projects.get(i);
            if (!(item instanceof Alias || item instanceof UnboundAlias)) {
                continue;
            }
            Expression value = item.child(0);
            boolean mixedArray = isMixedArrayConstructor(value)
                    && !value.children().stream().allMatch(Literal.class::isInstance);
            if (!(value instanceof Literal) && !mixedArray) {
                continue;
            }
            String name = item instanceof UnboundAlias ? ((UnboundAlias) item).getAlias().orElse("")
                    : item.getName();
            int ordinal = i + 1;
            boolean consumed = order.stream().anyMatch(key -> key.getExpr().anyMatch(expr ->
                    (expr instanceof UnboundSlot && ((UnboundSlot) expr).getName().equalsIgnoreCase(name))
                            || (expr instanceof IntegerLikeLiteral
                                && ((IntegerLikeLiteral) expr).isValueInRange(ordinal, ordinal))));
            if (!consumed) {
                if (mixedArray) {
                    independentArrays.add(value);
                } else {
                    independentScalarParents.add(item);
                }
            }
        }
    }

    /**
     * The whole-tree parameterization transform: the builder IS an
     * SPMPlanTreeSupport.ExprTransform, so the plan walk can hand it the query
     * BLOCK and projection ITEM scopes of the expressions it visits (see
     * SPMPlanTreeSupport.ExprTransform.enterQueryBlock). Passing a bare lambda
     * instead would lose those scopes and merge independent literals into one placeholder
     * id.
     */
    @Override
    public Expression apply(Expression expr) {
        beginExpressionRoot();
        return expr.accept(this, null);
    }

    /**
     * Transform of a SUBQUERY expression's own plan tree: every expression the walk hands
     * over is a block ROOT (the child-position sentinel -1), and the query-block /
     * projection-item scope hooks are forwarded to the enclosing builder so nested
     * derived tables keep their own block ids.
     */
    private final class SubqueryBlockTransform implements SPMPlanTreeSupport.ExprTransform {
        @Override
        public Expression apply(Expression expr) {
            beginExpressionRoot();
            childIndexStack.push(-1);
            try {
                return expr.accept(SPMPlaceholderBuilder.this, null);
            } finally {
                childIndexStack.pop();
            }
        }

        @Override
        public void setGroupByMirrorLookup(java.util.function.Function<String, Expression> lookup) {
            SPMPlaceholderBuilder.this.setGroupByMirrorLookup(lookup);
        }

        @Override
        public void noteParameterizedGroupingTarget(Expression target) {
            SPMPlaceholderBuilder.this.noteParameterizedGroupingTarget(target);
        }

        @Override
        public void enterQueryBlock() {
            SPMPlaceholderBuilder.this.enterQueryBlock();
        }

        @Override
        public void exitQueryBlock() {
            SPMPlaceholderBuilder.this.exitQueryBlock();
        }

        @Override
        public void enterProjectionItem(int index) {
            SPMPlaceholderBuilder.this.enterProjectionItem(index);
        }

        @Override
        public void exitProjectionItem() {
            SPMPlaceholderBuilder.this.exitProjectionItem();
        }
    }

    /**
     * Enters a nested query block (see
     * org.apache.doris.nereids.spm.SPMPlanTreeSupport.ExprTransform.enterQueryBlock):
     * the block gets its own monotonic id, the enclosing one is restored by
     * exitQueryBlock.
     */
    @Override
    public void enterQueryBlock() {
        blockIdStack.push(currentBlockId);
        currentBlockId = nextBlockId++;
        // the root-ordinal counting is per BLOCK as well: a nested block's roots must not
        // shift the enclosing block's ordinals (and vice versa), and the enclosing counters
        // resume on exit
        rootOrdinalStack.push(nextRootOrdinal);
        nextRootOrdinal = 0;
        currentRootOrdinalStack.push(currentRootOrdinal);
        currentRootOrdinal = -1;
    }

    /** Leaves the current nested query block and restores the enclosing block id. */
    @Override
    public void exitQueryBlock() {
        if (!blockIdStack.isEmpty()) {
            currentBlockId = blockIdStack.pop();
        }
        if (!rootOrdinalStack.isEmpty()) {
            nextRootOrdinal = rootOrdinalStack.pop();
        }
        if (!currentRootOrdinalStack.isEmpty()) {
            currentRootOrdinal = currentRootOrdinalStack.pop();
        }
    }

    /**
     * Enters one projection item of a projection-like list: every literal of its subtree
     * carries this position, so two equally shaped literals in different items (or in a
     * projection and in a filter) never share one placeholder id.
     */
    @Override
    public void enterProjectionItem(int index) {
        projectItemStack.push(index);
    }

    /** Leaves the current projection item. */
    @Override
    public void exitProjectionItem() {
        if (!projectItemStack.isEmpty()) {
            projectItemStack.pop();
        }
    }

    /** Position of the projection item currently being visited; -1 outside a SELECT list. */
    private int currentProjectItem() {
        Integer top = projectItemStack.peek();
        return top == null ? -1 : top;
    }

    /** Position of the expression currently being visited inside its direct parent; -1 at a root. */
    private int currentChildIndex() {
        Integer top = childIndexStack.peek();
        return top == null ? -1 : top;
    }

    /**
     * The occurrence path of the literal currently being visited: the child positions from the
     * transformed EXPRESSION ROOT down to the literal, rendered as "0/1/..." (empty for a
     * root literal). Two equal literals can sit under structurally EQUAL parents at
     * different places of one root ("a = 1 AND a = 1": the parents are the two And
     * children), and only the path tells those independent slots apart - see
     * PlaceholderKey.occurrencePath.
     */
    private String currentOccurrencePath() {
        if (childIndexStack.isEmpty()) {
            return "";
        }
        Object[] positions = childIndexStack.toArray();
        StringBuilder sb = new StringBuilder();
        for (int i = positions.length - 1; i >= 0; i--) {
            int position = (Integer) positions[i];
            if (position == -1) {
                // A subquery's expression root starts a new path, independent of its caller.
                sb.setLength(0);
                continue;
            }
            if (sb.length() > 0) {
                sb.append('/');
            }
            sb.append(position);
        }
        return sb.toString();
    }

    // literal -> single-value placeholder.

    /** Tests a parsed builtin name or the corresponding bound struct constructor. */
    private static boolean isStructCall(Expression expression, boolean named) {
        if (expression instanceof UnboundFunction) {
            UnboundFunction call = (UnboundFunction) expression;
            return (call.getDbName() == null || call.getDbName().isEmpty())
                    && (named ? "named_struct" : "struct").equalsIgnoreCase(call.getName());
        }
        return named ? expression instanceof CreateNamedStruct : expression instanceof CreateStruct;
    }

    @Override
    public Expression visitLiteral(Literal literal, Expression parent) {
        // A constant SELECT item can itself be a grouping key. GROUPING(1) is
        // a reference to that expression, not a fresh independent value.
        if (groupByMirrorLookup != null && SPMPlanTreeSupport.groupingFunctionName(parent) != null) {
            Expression mirror = groupByMirrorLookup.apply(SPMPlanTreeSupport.expressionIdentity(literal));
            if (mirror != null) {
                return mirror;
            }
        }
        // The named struct's labels are literal selectors. Only its field values can vary.
        if (isStructCall(parent, true) && currentChildIndex() % 2 == 0) {
            return literal;
        }
        if (!SPMTypeAdmission.supportedValue(literal)) {
            return literal;
        }
        boolean scalar = !(literal instanceof ArrayLiteral);
        boolean directProject = scalar && independentScalarParents.contains(parent);
        // Even a fixed NULL needs a marker. Otherwise coercion replaces it with a typed NULL
        // and replay pins the capture-time common type (e.g. CASE ... ELSE NULL END).
        // This flag controls only whether callers can switch between NULL and a non-NULL value.
        boolean nullReplaceable = scalar && (directProject || parent instanceof Cast
                || parent instanceof ComparisonPredicate || independentArrays.contains(parent));
        // Deduplicate by value + parent structure + child position: a literal reuses an
        // existing id only when the value, the parent expression structure AND the
        // position inside that parent all match. The position is required - the two
        // operands of "1 + 1" share one parent structure but are different positions,
        // and a similar query may carry different values there (one shared id would make
        // the two occurrences resolve to the same user value and never match).
        int childIndex = currentChildIndex();
        long blockId = currentBlockId;
        int projectItem = currentProjectItem();
        long rootOrdinal = currentRootOrdinal;
        String occurrencePath = currentOccurrencePath();
        PlaceholderKey key = PlaceholderKey.of(literal, parent, childIndex,
                blockId, projectItem, rootOrdinal, occurrencePath, parentSignatures);
        Expression existing = placeholderIndex.get(key);
        if (existing != null) {
            return existing;
        }
        long id = nextId++;
        SpmConstVar placeholder = new SpmConstVar(id, literal, directProject, nullReplaceable);
        placeholderIndex.put(key, placeholder);
        return placeholder;
    }

    // IN (constant list) -> list placeholder.

    @Override
    public Expression visitInPredicate(InPredicate inPredicate, Expression parent) {
        // Rewrite the compareExpr first (its parent is the InPredicate, position 0 in
        // InPredicate.children; the options take positions 1..n below)
        Expression newCompare;
        childIndexStack.push(0);
        try {
            newCompare = inPredicate.getCompareExpr().accept(this, inPredicate);
        } finally {
            childIndexStack.pop();
        }

        if (inPredicate.optionsAreLiterals()
                && inPredicate.getOptions().stream()
                        .allMatch(SPMTypeAdmission::supportedLiteral)) {
            // The whole constant list -> SpmConstList. Deduplicate like a scalar
            // literal: an identical IN predicate (same value list, same parent
            // structure, same child position) reuses the existing placeholder id. This
            // keeps the ids shared between the bind tree and the (separately parsed)
            // plan tree, so the values extracted against the bind tree substitute into
            // the plan tree.
            int childIndex = currentChildIndex();
            long blockId = currentBlockId;
            int projectItem = currentProjectItem();
            long rootOrdinal = currentRootOrdinal;
            String occurrencePath = currentOccurrencePath();
            PlaceholderKey key = PlaceholderKey.of(inPredicate, parent, childIndex,
                    blockId, projectItem, rootOrdinal, occurrencePath, parentSignatures);
            Expression existing = placeholderIndex.get(key);
            if (existing != null) {
                return existing;
            }
            long id = nextId++;
            SpmConstList list = SpmConstList.of(id, inPredicate.getOptions());
            InPredicate placeholder = new InPredicate(newCompare, ImmutableList.of(list));
            placeholderIndex.put(key, placeholder);
            return placeholder;
        }

        // Non-constant list (contains subqueries/expressions): rewrite each child under
        // its OWN position. Visiting every option with the same (stale outer) child index
        // merged repeated values - "a IN (1, b, 1)" gave the two 1 positions one
        // placeholder id, and a structurally matching "a IN (2, b, 3)" was then rejected
        // by the one-id-one-value rule. Positions mirror InPredicate.children.
        List<Expression> newOptions = new ArrayList<>(inPredicate.getOptions().size());
        for (int i = 0; i < inPredicate.getOptions().size(); i++) {
            Expression option = inPredicate.getOptions().get(i);
            childIndexStack.push(i + 1);
            Expression newOption;
            try {
                newOption = option.accept(this, inPredicate);
            } finally {
                childIndexStack.pop();
            }
            newOptions.add(newOption);
        }
        return new InPredicate(newCompare, newOptions);
    }

    // subquery (constants inside subqueries are parameterized too).

    @Override
    public Expression visitSubqueryExpr(SubqueryExpr subqueryExpr, Expression parent) {
        // parameterize the InSubquery compare expression (its placeholder id must stay in
        // sync with the user side during matching)
        Expression newCompare = subqueryExpr instanceof InSubquery
                ? ((InSubquery) subqueryExpr).getCompareExpr().accept(this, subqueryExpr) : null;
        // Parameterize supported literal positions in the subquery plan (filters, having,
        // projections, aggregate... and nested subqueries recursively). The
        // expressions of the subquery plan are NEW roots: push the root sentinel so a
        // bare-literal root records -1 instead of a stale outer child index. The plan
        // is also a NEW query block (see enterQueryBlock), restored afterwards so
        // sibling subqueries get distinct ids while the outer block numbering resumes.
        enterQueryBlock();
        LogicalPlan newPlan;
        // A subquery plan is a NEW query block: the GROUP BY mirror window of the clause
        // being transformed (see setGroupByMirrorLookup) must NOT leak into it - its
        // expressions are not copies of the outer aggregate's group-by keys, and reusing
        // the outer placeholder ids across blocks would break the per-block value model.
        java.util.function.Function<String, Expression> savedMirror = groupByMirrorLookup;
        groupByMirrorLookup = null;
        try {
            LogicalPlan subquery = subqueryExpr.getQueryPlan();
            LogicalPlan body = SPMSubquerySupport.selectBody(subquery);
            if (subqueryExpr instanceof Exists && !SPMSubquerySupport.literalProjection(body).isEmpty()) {
                // EXISTS only consumes rows. A SELECT without FROM has no input to parameterize.
                newPlan = subquery;
                if (body instanceof LogicalProject) {
                    LogicalPlan child = SPMPlanTreeSupport.transform(
                            (LogicalPlan) body.child(0), new SubqueryBlockTransform());
                    LogicalPlan project = (LogicalPlan) body.withChildren(List.of(child));
                    newPlan = body == subquery ? project : (LogicalPlan) subquery.withChildren(List.of(project));
                }
            } else {
                newPlan = SPMPlanTreeSupport.transform(subquery, new SubqueryBlockTransform());
            }
        } finally {
            groupByMirrorLookup = savedMirror;
            exitQueryBlock();
        }
        if (newPlan == subqueryExpr.getQueryPlan() && newCompare == null) {
            return subqueryExpr;
        }
        Expression rebuilt = SPMSubquerySupport.rebuildSubquery(subqueryExpr, newPlan);
        if (newCompare != null && rebuilt instanceof InSubquery) {
            InSubquery in = (InSubquery) rebuilt;
            return new InSubquery(newCompare, in.getQueryPlan(), in.getCorrelateSlots(),
                    in.getTypeCoercionExpr(), in.isNot());
        }
        return rebuilt;
    }

    /** Fixed signature inputs must remain evaluable, including implicit casts inside their expressions. */
    public static boolean isFixedSignatureArgument(Function call, int position) {
        String name = call.getName().toLowerCase(Locale.ROOT);
        return (position == 0 && (SPMContextFunctions.isPrecisionCall(call) || name.equals("stack")))
                || (position == 1 && FIXED_RETURN_TYPE_SECOND_ARGUMENT.contains(name));
    }

    /** These values determine binding or structural selection, not a runtime operand. */
    private static boolean isBindingFixedArgument(Expression expr, int position) {
        if (expr instanceof DereferenceExpression) {
            // Keep the selector literal. Descend through chained dots to a STRUCT constructor,
            // leaving other inputs (including MAP and VARIANT) concrete.
            Expression input = expr.child(0);
            return position == 1 || !(input instanceof DereferenceExpression
                    || isStructCall(input, false) || isStructCall(input, true));
        }
        if (!(expr instanceof UnboundFunction)) {
            return false;
        }
        UnboundFunction call = (UnboundFunction) expr;
        if (call.getDbName() != null && !call.getDbName().isEmpty()) {
            return false;
        }
        String name = call.getName().toLowerCase(Locale.ROOT);
        return (SPMPayloads.isCharacterCastTruncation(expr) && position > 0)
                || (Set.of("element_at", "struct_element").contains(name) && position == 1)
                || isFixedSignatureArgument(call, position)
                // Dictionary identity and selected columns determine the lookup signature.
                || (Set.of("dict_get", "dict_get_many").contains(name) && position < 2)
                || ((name.startsWith("get_json_") || name.startsWith("jsonb_extract")
                        || name.startsWith("json_extract")) && position > 0
                        && !(call.arity() == 2 && call.child(1) instanceof StringLikeLiteral
                                && TYPED_JSON_EXTRACTORS.contains(name)))
                || (name.equals("json_object") && position % 2 == 0)
                || (name.equals("named_struct") && position % 2 == 0)
                || (name.equals("array") && isNestedArrayLiteral(call.child(position)))
                || (name.equals("map") && expr.children().stream().allMatch(Literal.class::isInstance));
    }

    private static boolean isMixedArrayConstructor(Expression parent) {
        if (!(parent instanceof UnboundFunction)) {
            return false;
        }
        UnboundFunction call = (UnboundFunction) parent;
        return (call.getDbName() == null || call.getDbName().isEmpty()) && call.getName().equalsIgnoreCase("array")
                && call.children().stream().anyMatch(child -> !child.isNullLiteral());
    }

    // Keep nested literal arrays fixed, but still visit expressions such as ARRAY(ARRAY(k, 1)).
    private static boolean isNestedArrayLiteral(Expression child) {
        return child instanceof ArrayLiteral || (child instanceof UnboundFunction
                && ((UnboundFunction) child).getName().equalsIgnoreCase("array")
                && child.children().stream().allMatch(Literal.class::isInstance));
    }

    // default: rebuild children bottom-up (parent-aware).

    @Override
    public Expression visit(Expression expr, Expression parent) {
        // A GROUP BY mirror window (see setGroupByMirrorLookup) makes a nested copy of an
        // already parameterized group-by expression reuse THAT expression (its placeholder
        // ids): the analyzer only accepts
        // "GROUP BY substr(x, 1, 20)... ORDER BY / HAVING substr(x, 1, 20)" when the two
        // copies are literally equal, and two independently parameterized copies never are
        // (each occurrence is its own expression root, see visitLiteral).
        if (groupByMirrorLookup != null) {
            // the KEY is the SCOPE-AWARE identity, not the rendered text (see
            // SPMPlanTreeSupport.expressionIdentity): db1.f(x) and db2.f(x) render identically
            // and would otherwise share one mirror entry
            Expression mirror = groupByMirrorLookup.apply(
                    SPMPlanTreeSupport.expressionIdentity(expr));
            if (mirror != null) {
                return mirror;
            }
        }
        if (SPMContextFunctions.isPrecisionCall(expr) || SPMContextFunctions.isFixedCompoundZoneCast(expr)) {
            return expr;
        }
        List<Expression> children = expr.children();
        if (children.isEmpty()) {
            return expr;
        }
        boolean changed = false;
        List<Expression> newChildren = new ArrayList<>(children.size());
        for (int i = 0; i < children.size(); i++) {
            Expression child = children.get(i);
            if (isBindingFixedArgument(expr, i)
                    || SPMContextFunctions.isExplicitAiResourceArgument(expr, i)
                    || SPMContextFunctions.isExplicitUuidTimezoneArgument(expr, i)) {
                newChildren.add(child);
                continue;
            }
            // Each child's parent is this expression; remember its position so sibling
            // literals ("1 + 1") never merge into one placeholder id.
            childIndexStack.push(i);
            Expression newChild;
            try {
                newChild = child.accept(this, expr);
            } finally {
                childIndexStack.pop();
            }
            newChildren.add(newChild);
            if (newChild != child) {
                changed = true;
            }
        }
        if (!changed) {
            return expr;
        }
        try {
            return expr.withChildren(newChildren);
        } catch (RuntimeException e) {
            // A failed rebuild cannot silently keep a concrete subtree that the matcher
            // will treat as parameterized.
            throw new org.apache.doris.nereids.exceptions.AnalysisException(
                    "SPM cannot parameterize " + expr.getClass().getSimpleName(), e);
        }
    }
}
