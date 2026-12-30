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

package org.apache.doris.nereids.spm.matcher;

import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.spm.SPMPlanTreeSupport;
import org.apache.doris.nereids.spm.placeholder.SPMSubquerySupport;
import org.apache.doris.nereids.spm.placeholder.SpmConstList;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.InPredicate;
import org.apache.doris.nereids.trees.expressions.InSubquery;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Replaces unqualified marker function calls in a parsed frozen plan expression. Scalar ids select matched
 * expressions; a list marker inside an IN predicate selects replacement options. Outer casts and operators remain
 * in place. The caller checks for unresolved marker calls before using the rewritten plan.
 */
public class SPMFrozenTreeReplacer extends ExpressionVisitor<Expression, Map<Long, Expression>> {

    /** Function name of the scalar placeholder as printed into the frozen planSql. */
    public static final String CONST_VAR_FUNC = "_spm_const_var";

    /** Function name of the IN-list placeholder as printed into the frozen planSql. */
    public static final String CONST_LIST_FUNC = "_spm_const_list";

    private static final Pattern DECIMAL_V3_TARGET = Pattern.compile("DECIMALV3\\(([0-9]+), *([0-9]+)\\)");

    private final Set<Long> requiredScalarIds;
    private final Set<Long> observedIds = new HashSet<>();
    private final Map<Long, String> rejectedIds = new HashMap<>();

    public SPMFrozenTreeReplacer() {
        this(Set.of());
    }

    /** Tracks required scalar markers during the capture-time validation. */
    public SPMFrozenTreeReplacer(Set<Long> requiredScalarIds) {
        this.requiredScalarIds = requiredScalarIds;
    }

    /** Required markers that were absent from the rendered tree, not rejected by admission. */
    public Set<Long> missingIds() {
        Set<Long> missing = new HashSet<>(requiredScalarIds);
        missing.removeAll(observedIds);
        return missing;
    }

    /** Rejected marker roles/targets; literal values are intentionally not logged. */
    public Map<Long, String> rejectedIds() {
        return Map.copyOf(rejectedIds);
    }

    /**
     * Returns whether the expression is a frozen-tree placeholder call
     * (_spm_const_var(id) / _spm_const_list(id)) that was NOT substituted
     * such an expression must never reach the analyzer (the function is not registered),
     * so a rewritten tree containing one must be rejected by the caller.
     */
    public static boolean isUnsubstitutedPlaceholder(Expression expr) {
        if (expr instanceof UnboundFunction) {
            UnboundFunction function = (UnboundFunction) expr;
            // The marker is emitted by SPM itself, ALWAYS as an unqualified call. A
            // QUALIFIED call such as db._spm_const_var(1) is a legal user UDF reference:
            // classifying it as a placeholder would let the replacer replace the whole
            // real function call by the user's literal (returning the literal instead of
            // evaluating the UDF).
            String dbName = function.getDbName();
            if (dbName != null && !dbName.isEmpty()) {
                return false;
            }
            String name = function.getName();
            if (!CONST_VAR_FUNC.equalsIgnoreCase(name) && !CONST_LIST_FUNC.equalsIgnoreCase(name)) {
                return false;
            }
            // A malformed marker in trusted frozen SQL must also fail closed.
            return true;
        }
        return false;
    }

    /** Returns the id of an unqualified frozen marker, or null for an ordinary expression. */
    public static Long frozenPlaceholderId(Expression expr) {
        return isUnsubstitutedPlaceholder(expr) ? placeholderId((UnboundFunction) expr) : null;
    }

    @Override
    public Expression visit(Expression expr, Map<Long, Expression> placeholderValues) {
        // default: rebuild the children bottom-up (a CAST / arithmetic / comparison /
        // function around a placeholder is preserved, only the placeholder is replaced)
        List<Expression> children = expr.children();
        if (children.isEmpty()) {
            return expr;
        }
        boolean changed = false;
        List<Expression> newChildren = new ArrayList<>(children.size());
        for (Expression child : children) {
            Expression newChild = child.accept(this, placeholderValues);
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
            return expr;
        }
    }

    @Override
    public Expression visitUnboundFunction(UnboundFunction function,
            Map<Long, Expression> placeholderValues) {
        // a scalar placeholder call: _spm_const_var(id) -> the user actual value.
        // Only the UNQUALIFIED marker call with an integer-literal id is a placeholder -
        // db._spm_const_var(1) is a real UDF reference and must be evaluated normally
        // (see isUnsubstitutedPlaceholder).
        if (CONST_VAR_FUNC.equalsIgnoreCase(function.getName())
                && (function.getDbName() == null || function.getDbName().isEmpty())) {
            Long id = placeholderId(function);
            if (id != null) {
                observedIds.add(id);
                Expression userValue = placeholderValues.get(id);
                if (userValue != null && admits(function, List.of(userValue))) {
                    if (requiredScalarIds.contains(id)) {
                        requiredScalarIds.remove(id);
                    }
                    return userValue;
                }
                rejectedIds.putIfAbsent(id, userValue == null ? "MISSING_VALUE" : "SCALAR_ADMISSION");
                // no extracted value (plan-only placeholder): leave it for the caller's
                // safety net (isUnsubstitutedPlaceholder) to reject
                return function;
            }
            // NOT the marker: a real global UDF of the same name whose first argument is
            // not an integer literal. Its OTHER arguments may still carry genuine markers
            // returning the call unchanged left them substituted never,
            // and the residue scan then rejected a persisted frozen baseline that has no
            // parameterized-tree fallback. Fall through and rebuild the arguments.
        }
        // A list marker is only legal as the sole option of an IN. Record a misplaced
        // marker as rejected rather than claiming the renderer removed it.
        if (CONST_LIST_FUNC.equalsIgnoreCase(function.getName()) && isUnsubstitutedPlaceholder(function)) {
            Long id = placeholderId(function);
            if (id != null) {
                observedIds.add(id);
                rejectedIds.putIfAbsent(id, "LIST_POSITION");
            }
        }
        // a non-placeholder function (e.g. substr(...) whose arguments may still carry
        // placeholders): recurse into the arguments
        return super.visitUnboundFunction(function, placeholderValues);
    }

    @Override
    public Expression visitInPredicate(InPredicate inPredicate,
            Map<Long, Expression> placeholderValues) {
        // _spm_const_list(id) as the single option: replace with the user's actual IN
        // list (the whole user-side IN predicate carries the options). Type coercion
        // wraps the placeholder in a CAST (x IN (CAST(_spm_const_list(id) AS...))), so
        // the list call must be detected THROUGH the wrapper.
        if (inPredicate.getOptions().size() == 1) {
            UnboundFunction listFn = findConstListCall(inPredicate.getOptions().get(0));
            if (listFn != null) {
                Long id = placeholderId(listFn);
                if (id != null) {
                    observedIds.add(id);
                    Expression userValue = placeholderValues.get(id);
                    if (userValue instanceof InPredicate && admits(listFn, ((InPredicate) userValue).getOptions())) {
                        if (requiredScalarIds.contains(id)) {
                            requiredScalarIds.remove(id);
                        }
                        InPredicate userIn = (InPredicate) userValue;
                        // keep the frozen compare expression (substituting any scalar
                        // placeholders still inside it) and adopt the user option list
                        Expression newCompare = inPredicate.getCompareExpr().accept(this,
                                placeholderValues);
                        return new InPredicate(newCompare, userIn.getOptions());
                    }
                    if (userValue instanceof SpmConstList && admits(listFn, ((SpmConstList) userValue).getValues())) {
                        // The CREATE-time replan probe supplies the placeholder's OWN
                        // retained values (there is no user predicate yet): adopt them
                        // as the option list so the frozen text can be VALIDATED
                        // instead of accepted unvalidated.
                        if (requiredScalarIds.contains(id)) {
                            requiredScalarIds.remove(id);
                        }
                        SpmConstList list = (SpmConstList) userValue;
                        Expression newCompare = inPredicate.getCompareExpr().accept(this,
                                placeholderValues);
                        return new InPredicate(newCompare, list.getValues());
                    }
                    rejectedIds.putIfAbsent(id, userValue == null ? "MISSING_VALUE" : "LIST_ADMISSION");
                }
            }
        }
        return super.visitInPredicate(inPredicate, placeholderValues);
    }

    // subquery substitution.

    @Override
    public Expression visitSubqueryExpr(SubqueryExpr subqueryExpr,
            Map<Long, Expression> placeholderValues) {
        // The generic visit only walks Expression.children: a SubqueryExpr's own
        // queryPlan is out-of-band (IN / EXISTS / scalar / residual NOT IN), so its
        // placeholders must be substituted by recursing into the plan explicitly -
        // mirroring SPMPlaceholderBuilder. Without this, a
        // residual LEFT NULL_AWARE ANTI JOIN frozen as
        // NOT IN (SELECT... WHERE... _spm_const_var(...)) keeps the call inside the
        // subquery plan, the residue scan rejects the replay and a reloaded frozen row
        // has no usable fallback either.
        Expression newCompare = subqueryExpr instanceof InSubquery
                ? ((InSubquery) subqueryExpr).getCompareExpr().accept(this, placeholderValues) : null;
        LogicalPlan newPlan = SPMPlanTreeSupport.transform(
                subqueryExpr.getQueryPlan(), expr -> expr.accept(this, placeholderValues));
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

    /**
     * Finds the _spm_const_list(id) call under an IN option, looking THROUGH the
     * type-coercion CAST wrapper (x IN (CAST(_spm_const_list(id) AS T))). Returns null
     * when the option is not (a wrapper of) the list placeholder call.
     */
    private static UnboundFunction findConstListCall(Expression option) {
        if (option instanceof UnboundFunction) {
            UnboundFunction fn = (UnboundFunction) option;
            // same namespace rule as every other placeholder classification: a QUALIFIED
            // call is a real user function, never SPM's marker
            if (fn.getDbName() != null && !fn.getDbName().isEmpty()) {
                return null;
            }
            return CONST_LIST_FUNC.equalsIgnoreCase(fn.getName()) ? fn : null;
        }
        if (option instanceof org.apache.doris.nereids.trees.expressions.Cast
                || option instanceof org.apache.doris.nereids.trees.expressions.TryCast) {
            return option.children().isEmpty() ? null : findConstListCall(option.child(0));
        }
        return null;
    }

    /**
     * Reads the first literal argument as a Number and converts it to a long id. Returns null when there is no
     * numeric literal argument; this helper does not check argument count or require an integer literal type.
     */
    private static Long placeholderId(UnboundFunction function) {
        if (function.children().isEmpty()) {
            return null;
        }
        Expression first = function.child(0);
        if (!(first instanceof IntegerLikeLiteral)) {
            return null;
        }
        IntegerLikeLiteral value = (IntegerLikeLiteral) first;
        return value.isValueInRange(1, Long.MAX_VALUE) ? value.getLongValue() : null;
    }

    // DecimalV3Type.toSql() on a marker describes the capture-time representable range.
    // Only the original literal enters the replay tree, so the caller need not enable Decimal256.
    private static DataType parseMarkerTarget(String sql) {
        if (sql.startsWith("ARRAY<") && sql.endsWith(">")) {
            return ArrayType.of(parseScalarTarget(sql.substring("ARRAY<".length(), sql.length() - 1)));
        }
        return parseScalarTarget(sql);
    }

    private static DataType parseScalarTarget(String sql) {
        Matcher decimal = DECIMAL_V3_TARGET.matcher(sql);
        if (decimal.matches()) {
            return DecimalV3Type.createDecimalV3TypeNotCheck256(
                    Integer.parseInt(decimal.group(1)), Integer.parseInt(decimal.group(2)));
        }
        return DataType.convertFromString(sql);
    }

    private boolean admits(UnboundFunction marker, List<Expression> values) {
        boolean list = CONST_LIST_FUNC.equalsIgnoreCase(marker.getName());
        if (values.isEmpty() || values.stream().anyMatch(value -> list
                ? !SPMTypeAdmission.supportedLiteral(value) : !SPMTypeAdmission.supportedValue(value))) {
            return false;
        }
        if (list && marker.arity() < 2) {
            return false;
        }
        for (int i = 1; i < marker.arity(); i++) {
            if (!(marker.child(i) instanceof StringLikeLiteral)) {
                return false;
            }
            DataType target;
            try {
                target = parseMarkerTarget(((StringLikeLiteral) marker.child(i)).getStringValue());
            } catch (RuntimeException e) {
                return false;
            }
            if ((list && target.isNullType()) || values.stream().anyMatch(value -> list
                    ? !SPMTypeAdmission.admitsListItem(value, target) : !SPMTypeAdmission.admits(value, target))) {
                rejectedIds.put(placeholderId(marker), "TARGET_ADMISSION:" + target.toSql());
                return false;
            }
        }
        return true;
    }

}
