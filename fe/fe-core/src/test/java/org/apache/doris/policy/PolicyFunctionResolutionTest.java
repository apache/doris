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

package org.apache.doris.policy;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionLookupScope;
import org.apache.doris.catalog.FunctionRegistry;
import org.apache.doris.common.FeConstants;
import org.apache.doris.common.jmockit.Deencapsulation;
import org.apache.doris.mtmv.MTMVCache;
import org.apache.doris.mtmv.MTMVPlanUtil;
import org.apache.doris.nereids.CascadesContext;
import org.apache.doris.nereids.StatementContext;
import org.apache.doris.nereids.analyzer.PolicyExpressionScope;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.SubqueryExpr;
import org.apache.doris.nereids.trees.expressions.functions.FunctionBuilder;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lower;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Ltrim;
import org.apache.doris.nereids.trees.expressions.functions.udf.PythonUdf;
import org.apache.doris.nereids.trees.expressions.literal.IntegerLiteral;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.utframe.TestWithFeService;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * The function names in a row policy's predicate are resolved the same way in every session.
 *
 * <p>Inside a policy an unqualified name is the built-in function of that name if there is one, otherwise a user
 * function of the database of the table the policy is on, otherwise a global user function. The session variable
 * {@code prefer_udf_over_builtin} and the session's current database are not consulted. A qualified name is the
 * user function of the database it names, otherwise a global user function, and an expression outside a policy is
 * resolved with the session, as before.
 *
 * <p>The rule covers the policy's own text and the statement that binds it: the body of a view or of an alias
 * function that the policy reaches binds by its own rule, with the scope suspended, and a statement planned under
 * a statement context of its own binds by its own rule. No function lookup in
 * the policy's own text depends on a privilege of the reading account, and neither does the lookup of a qualified
 * name in the body of an alias function that the policy calls.
 *
 * <p>Each case analyzes one statement in four sessions: two current databases, the variable off and on. The
 * statement's own select item calls the name the policy calls and is checked too: it follows the session. That
 * shows the user functions of the fixture can be reached at all, so a policy call that resolves to one function
 * in all four sessions is the rule at work.
 */
public class PolicyFunctionResolutionTest extends TestWithFeService {

    // The database of the policy's table, and a second database with user functions of its own.
    private static final String DB = "policy_fn_home";
    private static final String OTHER_DB = "policy_fn_other";
    private static final String TBL = DB + ".people";
    private static final String REGIONS = DB + ".regions";
    private static final String VIEW = DB + ".people_view";
    // A view read in a policy's subquery.
    private static final String REGION_NAMES = DB + ".region_names";
    // A view whose body calls a function that is dropped after the view is created.
    private static final String DANGLING_VIEW = DB + ".dangling_view";
    // A view of the policy's table, in the other database.
    private static final String PEOPLE_WINDOW = OTHER_DB + ".people_window";
    // A view whose body calls PY_MARK.
    private static final String REGION_MARKS = DB + ".region_marks";
    private static final String USER = "policy_fn_user";
    // An account with SELECT on the policy's table only, and one with SELECT on PEOPLE_WINDOW only.
    private static final String TABLE_READER = "policy_fn_table_reader";
    private static final String VIEW_READER = "policy_fn_view_reader";

    // What each user function returns, so that a plan shows which function a call was resolved to.
    private static final String OTHER_LOWER = "zz_other_lower";
    private static final String GLOBAL_LTRIM = "zz_global_ltrim";
    private static final String HOME_HELPER = "zz_home_helper";
    private static final String OTHER_HELPER = "zz_other_helper";
    // A user function of the policy table's database that is not an alias function, and an alias function of that
    // database whose body calls it by its qualified name.
    private static final String PY_MARK = "zz_py_mark";
    private static final String WRAP = "zz_wrap";

    @Override
    protected void runBeforeAll() throws Exception {
        FeConstants.runningUnitTest = true;
        createDatabase(DB);
        createDatabase(OTHER_DB);
        useDatabase(DB);
        createTable("create table " + TBL + " (id int, email varchar(64), region varchar(16))"
                + " distributed by hash(id) buckets 1 properties(\"replication_num\" = \"1\");");
        createTable("create table " + REGIONS + " (region varchar(16), name varchar(32))"
                + " distributed by hash(region) buckets 1 properties(\"replication_num\" = \"1\");");
        createView("create view " + VIEW + " as select id, email, region from " + TBL);

        // A user function of a database, with the name of a built-in.
        createFunction("CREATE ALIAS FUNCTION " + OTHER_DB + ".lower(VARCHAR(64)) WITH PARAMETER(a)"
                + " AS concat('" + OTHER_LOWER + "', left(a, 0))");
        // A global user function, with the name of another built-in.
        createFunction("CREATE GLOBAL ALIAS FUNCTION ltrim(VARCHAR(64)) WITH PARAMETER(a)"
                + " AS concat('" + GLOBAL_LTRIM + "', left(a, 0))");
        // A user function whose name no built-in has: one beside the policy's table, one in the other database.
        createFunction("CREATE ALIAS FUNCTION " + DB + ".zz_helper(VARCHAR(64)) WITH PARAMETER(a)"
                + " AS concat('" + HOME_HELPER + "', left(a, 0))");
        createFunction("CREATE ALIAS FUNCTION " + OTHER_DB + ".zz_helper(VARCHAR(64)) WITH PARAMETER(a)"
                + " AS concat('" + OTHER_HELPER + "', left(a, 0))");
        createFunction("CREATE FUNCTION " + DB + "." + PY_MARK + "(INT) RETURNS INT PROPERTIES ('type'='PYTHON_UDF',"
                + " 'symbol'='evaluate', 'runtime_version'='3.10.2', 'volatility'='immutable')");
        createFunction("CREATE ALIAS FUNCTION " + DB + "." + WRAP + "(INT) WITH PARAMETER(a) AS " + DB + "."
                + PY_MARK + "(a)");
        createView("create view " + REGION_MARKS + " as select region, " + DB + "." + PY_MARK + "(length(name))"
                + " as m from " + REGIONS);
        createView("create view " + REGION_NAMES + " as select lower(name) as lname from " + REGIONS);
        createView("create view " + PEOPLE_WINDOW + " as select id, email, region from " + TBL);
        createFunction("CREATE ALIAS FUNCTION " + DB + ".zz_dropped(VARCHAR(64)) WITH PARAMETER(a)"
                + " AS concat(a, '')");
        createView("create view " + DANGLING_VIEW + " as select zz_dropped(name) as v from " + REGIONS);
        executeNereidsSql("DROP FUNCTION " + DB + ".zz_dropped(VARCHAR(64))");

        addUser(USER, true);
        // SELECT on both databases as a whole: the registry looks for user functions in a database only for an
        // account that holds SELECT on the database itself.
        grantPriv("GRANT SELECT_PRIV ON internal." + DB + ".* TO '" + USER + "'@'%'");
        grantPriv("GRANT SELECT_PRIV ON internal." + OTHER_DB + ".* TO '" + USER + "'@'%'");
        addUser(TABLE_READER, true);
        grantPriv("GRANT SELECT_PRIV ON internal." + TBL + " TO '" + TABLE_READER + "'@'%'");
        addUser(VIEW_READER, true);
        grantPriv("GRANT SELECT_PRIV ON internal." + PEOPLE_WINDOW + " TO '" + VIEW_READER + "'@'%'");
    }

    /** A name that a built-in has is the built-in, in every session. */
    @Test
    public void testBuiltinNameIsTheBuiltinInEverySession() throws Exception {
        String policy = "p_plain";
        createRowPolicy(policy, TBL, "RESTRICTIVE", "lower(email) = 'u1@x.io'");
        try {
            inEverySession("select lower(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                assertPolicyCallsBuiltinLower(plan, 1);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /** A call nested in another, and calls under IF and concat, are bound in the same scope. */
    @Test
    public void testNestedCallsAreTheBuiltinInEverySession() throws Exception {
        String policy = "p_nested";
        createRowPolicy(policy, TBL, "RESTRICTIVE",
                "IF(concat(lower(lower(email)), '') = 'u1@x.io', true, lower(region) = 'eu')");
        try {
            inEverySession("select lower(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                assertPolicyCallsBuiltinLower(plan, 3);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /** Two RESTRICTIVE policies and a PERMISSIVE one, merged and split into conjuncts, each in its scope. */
    @Test
    public void testEachMergedPolicyIsTheBuiltinInEverySession() throws Exception {
        createRowPolicy("p_r1", TBL, "RESTRICTIVE", "lower(email) <> ''");
        createRowPolicy("p_r2", TBL, "RESTRICTIVE", "lower(region) = 'eu'");
        createRowPolicy("p_p1", TBL, "PERMISSIVE", "lower(email) = 'u1@x.io'");
        try {
            inEverySession("select lower(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertEquals(3, conjuncts.size(),
                        "the merged policies should reach the plan as the same three conjuncts as before: "
                                + conjuncts);
                for (Expression conjunct : conjuncts) {
                    Assertions.assertTrue(conjunct.anyMatch(Lower.class::isInstance),
                            "a conjunct of the merged policies does not call the built-in lower: "
                                    + conjunct.toSql());
                }
                assertPolicyCallsBuiltinLower(plan, 3);
            });
        } finally {
            dropRowPolicy("p_r1", TBL);
            dropRowPolicy("p_r2", TBL);
            dropRowPolicy("p_p1", TBL);
        }
    }

    /** Tables inside a CTE and a join, each with a policy of its own. */
    @Test
    public void testPoliciesOfTablesInCteAndJoinAreTheBuiltin() throws Exception {
        createRowPolicy("p_cte", TBL, "RESTRICTIVE", "lower(email) = 'u1@x.io'");
        createRowPolicy("p_join", REGIONS, "RESTRICTIVE", "lower(name) <> ''");
        try {
            inEverySession("with c as (select id, email, region from " + TBL + ")"
                    + " select lower(c.email) as own from c join " + REGIONS + " r on c.region = r.region",
                    (plan, currentDb, preferUdf) -> {
                        assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                        assertPolicyCallsBuiltinLower(plan, 2);
                    });
        } finally {
            dropRowPolicy("p_cte", TBL);
            dropRowPolicy("p_join", REGIONS);
        }
    }

    /** A row policy on a view: the filter put over the view is a policy expression like any other. */
    @Test
    public void testPolicyOnViewIsTheBuiltin() throws Exception {
        String policy = "p_view";
        createRowPolicy(policy, VIEW, "RESTRICTIVE", "lower(email) = 'u1@x.io'");
        try {
            inEverySession("select lower(email) as own from " + VIEW, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                assertPolicyCallsBuiltinLower(plan, 1);
            });
        } finally {
            dropRowPolicy(policy, VIEW);
        }
    }

    /** A global user function with the name of a built-in: the policy still calls the built-in. */
    @Test
    public void testGlobalUserFunctionOfBuiltinNameIsNotThePolicysCall() throws Exception {
        String policy = "p_global";
        createRowPolicy(policy, TBL, "RESTRICTIVE", "ltrim(email) = 'u1@x.io'");
        try {
            inEverySession("select ltrim(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, GLOBAL_LTRIM, preferUdf);
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertTrue(conjuncts.stream().anyMatch(c -> c.anyMatch(Ltrim.class::isInstance)),
                        "the policy's ltrim is not the built-in: " + conjuncts);
                assertNoneContains(conjuncts, GLOBAL_LTRIM);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /** A name no built-in has, written unqualified, is the user function of the policy table's database. */
    @Test
    public void testUnqualifiedUserFunctionComesFromThePolicyTablesDatabase() throws Exception {
        String policy = "p_helper";
        createRowPolicy(policy, TBL, "RESTRICTIVE", "zz_helper(email) = 'u1@x.io'");
        try {
            inEverySession("select zz_helper(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                // The statement's own unqualified call is the function of the session's current database.
                Expression own = selectItem(plan, "own");
                Assertions.assertTrue(own.toSql().contains(DB.equals(currentDb) ? HOME_HELPER : OTHER_HELPER),
                        "the statement's own call is not the function of the current database: " + own.toSql());
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertTrue(conjuncts.stream().anyMatch(c -> c.toSql().contains(HOME_HELPER)),
                        "the policy's function is not the one of its table's database: " + conjuncts);
                assertNoneContains(conjuncts, OTHER_HELPER);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /** A qualified name in a policy is resolved as written: the function of the database it names. */
    @Test
    public void testQualifiedNameIsResolvedAsWritten() throws Exception {
        String policy = "p_qualified";
        createRowPolicy(policy, TBL, "RESTRICTIVE", OTHER_DB + ".lower(email) = 'u1@x.io'");
        try {
            inEverySession("select id from " + TBL, (plan, currentDb, preferUdf) -> {
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertTrue(conjuncts.stream().anyMatch(c -> c.toSql().contains(OTHER_LOWER)),
                        "a qualified call in a policy is not the function it names: " + conjuncts);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /** Scopes nest, closing one restores the one it was opened in, and the last close leaves none. */
    @Test
    public void testLookupScopesNestAndRestore() {
        Assertions.assertNull(FunctionLookupScope.current());
        try (FunctionLookupScope outer = FunctionLookupScope.open(DB)) {
            Assertions.assertSame(outer, FunctionLookupScope.current());
            try (FunctionLookupScope inner = FunctionLookupScope.open(null)) {
                Assertions.assertSame(inner, FunctionLookupScope.current());
                Assertions.assertNull(inner.getDatabase());
            }
            Assertions.assertSame(outer, FunctionLookupScope.current());
            Assertions.assertEquals(DB, outer.getDatabase());
        }
        Assertions.assertNull(FunctionLookupScope.current(), "a closed scope stayed on the thread");
    }

    /**
     * An open scope names the database of an unqualified user function also where the names of a statement resolve
     * in a view's saved namespace: a policy's expression follows the one rule wherever its table is read. With no
     * scope open, only a global function is found there.
     */
    @Test
    public void testLookupScopeNamesTheDatabaseInAViewsSavedNamespace() {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        connectContext.setDatabase(OTHER_DB);
        StatementContext statement = createStatementCtx("SELECT 1");
        List<?> homeHelper = registry.findUdfBuilder(DB, "zz_helper");
        Assertions.assertFalse(homeHelper.isEmpty());
        Assertions.assertNotEquals(homeHelper, registry.findUdfBuilder(null, "zz_helper"),
                "outside both scopes the session's current database is looked in");
        statement.exchangeExternalViewQualifier(names -> names);
        try {
            Assertions.assertTrue(registry.findUdfBuilder(null, "zz_helper").isEmpty());
            try (FunctionLookupScope scope = FunctionLookupScope.open(DB)) {
                Assertions.assertSame(scope, FunctionLookupScope.current());
                Assertions.assertEquals(homeHelper, registry.findUdfBuilder(null, "zz_helper"));
            }
            try (FunctionLookupScope scope = FunctionLookupScope.open(null)) {
                Assertions.assertSame(scope, FunctionLookupScope.current());
                Assertions.assertTrue(registry.findUdfBuilder(null, "zz_helper").isEmpty());
            }
        } finally {
            statement.exchangeExternalViewQualifier(null);
            connectContext.setDatabase(dbBefore);
        }
    }

    /**
     * A lookup scope belongs to the statement that opened it: under another statement context on the same thread an
     * unqualified name resolves as with no scope open, and the scope answers again once its statement is back.
     */
    @Test
    public void testLookupScopeBelongsToTheStatementThatOpenedIt() throws Exception {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        connectContext.setDatabase(OTHER_DB);
        StatementContext statement = createStatementCtx("SELECT 1");
        List<?> homeHelper = registry.findUdfBuilder(DB, "zz_helper");
        List<?> sessionHelper = registry.findUdfBuilder(null, "zz_helper");
        Assertions.assertFalse(homeHelper.isEmpty());
        Assertions.assertFalse(sessionHelper.isEmpty());
        Assertions.assertNotEquals(homeHelper, sessionHelper);
        try (FunctionLookupScope scope = FunctionLookupScope.open(DB)) {
            Assertions.assertEquals(homeHelper, registry.findUdfBuilder(null, "zz_helper"));
            createStatementCtx("SELECT 2");
            try {
                Assertions.assertNull(FunctionLookupScope.current(),
                        "a lookup scope answered for a statement other than the one that opened it");
                Assertions.assertEquals(sessionHelper, registry.findUdfBuilder(null, "zz_helper"));
            } finally {
                connectContext.setStatementContext(statement);
            }
            Assertions.assertSame(scope, FunctionLookupScope.current());
            Assertions.assertEquals(homeHelper, registry.findUdfBuilder(null, "zz_helper"));
        } finally {
            connectContext.setDatabase(dbBefore);
        }
    }

    /**
     * A statement planned under a statement context of its own while a lookup scope is open binds by its own rule,
     * and the scope answers again when the planner returns.
     */
    @Test
    public void testPlannerUnderItsOwnStatementContextBindsByItsOwnRule() throws Exception {
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        connectContext.setDatabase(OTHER_DB);
        createStatementCtx("SELECT 1");
        try (FunctionLookupScope scope = FunctionLookupScope.open(DB)) {
            ConnectContext plannerContext = MTMVPlanUtil.createBasicMvContext(connectContext,
                    MTMVPlanUtil.DISABLE_RULES_WHEN_GENERATE_MTMV_CACHE,
                    connectContext.getSessionVariable().getAffectQueryResultInPlanVariables());
            String plan = MTMVCache.from("select zz_helper(email) as own from " + TBL, plannerContext,
                    false, true, connectContext, false).getOriginalFinalPlan().treeString();
            // With no scope, the unqualified name is the function of the planner's current database.
            Assertions.assertTrue(plan.contains(OTHER_HELPER), "the nested statement did not bind by its own rule: "
                    + plan);
            Assertions.assertFalse(plan.contains(HOME_HELPER), "the nested statement did not bind by its own rule: "
                    + plan);
            Assertions.assertSame(connectContext, ConnectContext.get());
            Assertions.assertSame(scope, FunctionLookupScope.current());
        } finally {
            connectContext.setThreadLocalInfo();
            connectContext.setDatabase(dbBefore);
        }
    }

    /**
     * A suspension removes the scope until it closes, also when the block inside it throws; a scope opened inside a
     * suspension is current until it closes.
     */
    @Test
    public void testSuspensionRemovesTheScopeUntilItCloses() {
        try (FunctionLookupScope outer = FunctionLookupScope.open(DB)) {
            try (FunctionLookupScope.Suspension ignored = FunctionLookupScope.suspend()) {
                Assertions.assertNull(FunctionLookupScope.current(), "a suspended scope is still current");
                try (FunctionLookupScope inner = FunctionLookupScope.open(OTHER_DB)) {
                    Assertions.assertSame(inner, FunctionLookupScope.current());
                }
                Assertions.assertNull(FunctionLookupScope.current(), "a scope closed inside a suspension stayed");
            }
            Assertions.assertSame(outer, FunctionLookupScope.current(), "the suspended scope is not back");
            Assertions.assertThrows(IllegalStateException.class, () -> {
                try (FunctionLookupScope.Suspension ignored = FunctionLookupScope.suspend()) {
                    Assertions.assertNull(FunctionLookupScope.current(), "a suspended scope is still current");
                    throw new IllegalStateException("the block inside the suspension failed");
                }
            });
            Assertions.assertSame(outer, FunctionLookupScope.current(),
                    "the suspended scope is not back after the block inside the suspension failed");
        }
        Assertions.assertNull(FunctionLookupScope.current(), "a closed scope stayed on the thread");
    }

    /** The names a policy writes in a subquery that reads a view follow the scope, in every session. */
    @Test
    public void testPolicyTextAroundAViewInItsSubqueryFollowsTheScope() throws Exception {
        String policy = "p_around_view";
        createRowPolicy(policy, TBL, "RESTRICTIVE",
                "region IN (SELECT lname FROM " + REGION_NAMES + " WHERE lower(lname) <> '')");
        try {
            inEverySession("select lower(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                List<Expression> policyText = new ArrayList<>();
                for (Expression conjunct : allFilterConjuncts(plan)) {
                    if (!conjunct.containsType(SubqueryExpr.class)) {
                        policyText.add(conjunct);
                    }
                }
                Assertions.assertTrue(policyText.stream().anyMatch(c -> c.anyMatch(Lower.class::isInstance)),
                        "the policy's own call in its subquery is not the built-in: " + policyText);
                assertNoneContains(policyText, OTHER_LOWER);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /**
     * The names a policy writes around a call of an alias function follow the scope, in every session: the alias
     * function is the one of the policy table's database, and the policy's other call is the built-in.
     */
    @Test
    public void testPolicyTextAroundAnAliasFunctionCallFollowsTheScope() throws Exception {
        String policy = "p_around_alias";
        createRowPolicy(policy, TBL, "RESTRICTIVE", "zz_helper(email) <> lower(region)");
        try {
            inEverySession("select lower(email) as own from " + TBL, (plan, currentDb, preferUdf) -> {
                assertOwnCallFollowsSession(plan, OTHER_LOWER, OTHER_DB.equals(currentDb) && preferUdf);
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertTrue(conjuncts.stream().anyMatch(c -> c.toSql().contains(HOME_HELPER)),
                        "the policy's alias function is not the one of its table's database: " + conjuncts);
                assertNoneContains(conjuncts, OTHER_HELPER);
                assertPolicyCallsBuiltinLower(plan, 1);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /** A view's body binds with the lookup scope suspended, and the scope is back also when that binding fails. */
    @Test
    public void testLookupScopeIsBackWhenAViewBodyFailsToBind() throws Exception {
        connectContext.setThreadLocalInfo();
        CascadesContext cascadesContext = createCascadesContext("select v from " + DANGLING_VIEW);
        try (FunctionLookupScope scope = FunctionLookupScope.open(DB)) {
            RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                    () -> PlanChecker.from(cascadesContext).analyze());
            Assertions.assertTrue(Throwables.getCausalChain(failure).stream()
                            .anyMatch(t -> String.valueOf(t.getMessage()).contains("zz_dropped")),
                    "the view's body did not fail to bind: " + failure);
            Assertions.assertSame(scope, FunctionLookupScope.current(),
                    "the lookup scope is not back after the view's body failed to bind");
        }
        Assertions.assertNull(FunctionLookupScope.current());
    }

    /**
     * Whether the database of the policy's table is searched for the policy's function does not depend on any
     * privilege of the reading account: TABLE_READER holds SELECT on the table only, VIEW_READER on a view of
     * another database only.
     */
    @Test
    public void testPolicyTablesDatabaseIsSearchedWithoutTheReadersPrivilege() throws Exception {
        createRowPolicy("p_table_reader", TBL, "RESTRICTIVE", "zz_helper(email) = 'u1@x.io'", TABLE_READER);
        createRowPolicy("p_view_reader", TBL, "RESTRICTIVE", "zz_helper(email) = 'u1@x.io'", VIEW_READER);
        try {
            SessionCheck policyTablesDatabase = (plan, currentDb, preferUdf) -> {
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertTrue(conjuncts.stream().anyMatch(c -> c.toSql().contains(HOME_HELPER)),
                        "the policy's function is not the one of its table's database: " + conjuncts);
                assertNoneContains(conjuncts, OTHER_HELPER);
            };
            inEverySession(TABLE_READER, "select id from " + TBL, policyTablesDatabase);
            inEverySession(VIEW_READER, "select id from " + PEOPLE_WINDOW, policyTablesDatabase);
        } finally {
            dropRowPolicy("p_table_reader", TBL);
            dropRowPolicy("p_view_reader", TBL);
        }
    }

    /**
     * With no lookup scope open, the reading account's SELECT on a database decides whether that database is
     * searched, for an unqualified name and for a qualified one; with a scope open, no privilege decides it.
     */
    @Test
    public void testReadersPrivilegeDecidesOnlyWithNoScopeOpen() throws Exception {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        createStatementCtx("SELECT 1");
        List<?> homeHelper = registry.findUdfBuilder(DB, "zz_helper");
        Assertions.assertFalse(homeHelper.isEmpty());
        useUser(TABLE_READER);
        connectContext.setDatabase(DB);
        try {
            Assertions.assertTrue(registry.findUdfBuilder(null, "zz_helper").isEmpty(),
                    "with no scope open a database was searched without the reading account's SELECT on it");
            List<?> outsideUnqualified = registry.findUdfBuilder(null, "zz_helper");
            List<?> outsideQualified = registry.findUdfBuilder(DB, "zz_helper");
            Assertions.assertTrue(outsideQualified.isEmpty(),
                    "with no scope open a database was searched without the reading account's SELECT on it");
            try (FunctionLookupScope ignored = FunctionLookupScope.open(DB)) {
                Assertions.assertEquals(homeHelper, registry.findUdfBuilder(null, "zz_helper"));
                Assertions.assertEquals(homeHelper, registry.findUdfBuilder(DB, "zz_helper"));
                try (FunctionLookupScope.Suspension view = FunctionLookupScope.suspend()) {
                    Assertions.assertEquals(outsideUnqualified, registry.findUdfBuilder(null, "zz_helper"),
                            "the scope is not suspended for a view's body");
                    Assertions.assertEquals(outsideQualified, registry.findUdfBuilder(DB, "zz_helper"),
                            "the scope is not suspended for a view's body");
                }
            }
        } finally {
            useUser("root");
            connectContext.setDatabase(dbBefore);
        }
    }

    /**
     * Inside a policy a qualified name is looked up in the database it names with no privilege test of the reading
     * account: TABLE_READER holds SELECT on the policy's table only.
     */
    @Test
    public void testQualifiedNameInAPolicyIsFoundWithoutTheReadersPrivilege() throws Exception {
        String policy = "p_qualified_reader";
        createRowPolicy(policy, TBL, "RESTRICTIVE",
                DB + ".zz_helper(email) <> " + OTHER_DB + ".zz_helper(region)", TABLE_READER);
        try {
            inEverySession(TABLE_READER, "select id from " + TBL, (plan, currentDb, preferUdf) -> {
                List<Expression> conjuncts = filterConjuncts(plan);
                for (String mark : new String[] {HOME_HELPER, OTHER_HELPER}) {
                    Assertions.assertTrue(conjuncts.stream().anyMatch(c -> c.toSql().contains(mark)),
                            "a qualified call in the policy is not the function it names: " + conjuncts);
                }
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /**
     * Inside a policy a qualified name in the body of an alias function that the policy calls is looked up with no
     * privilege test of the reading account: the body of WRAP calls PY_MARK of the policy table's database by that
     * name.
     */
    @Test
    public void testQualifiedNameInAnAliasBodyInAPolicyIsFoundWithoutTheReadersPrivilege() throws Exception {
        String policy = "p_alias_body";
        createRowPolicy(policy, TBL, "RESTRICTIVE", WRAP + "(id) = 1", TABLE_READER);
        try {
            inEverySession(TABLE_READER, "select id from " + TBL, (plan, currentDb, preferUdf) -> {
                List<Expression> conjuncts = filterConjuncts(plan);
                Assertions.assertTrue(conjuncts.stream()
                                .anyMatch(c -> c.anyMatch(PolicyFunctionResolutionTest::isPyMark)),
                        "the body of the policy's alias function is not bound: " + conjuncts);
            });
        } finally {
            dropRowPolicy(policy, TBL);
        }
    }

    /**
     * Each lookup of PY_MARK, a qualified name, made while a statement is bound, as the registry sees it: inside a
     * policy the body of an alias function is bound with the policy's lookup scope suspended and that name with no
     * privilege test of the reading account; the same body outside a policy, and a view's body that a policy reads,
     * bind by their own rule.
     */
    @Test
    public void testBodiesReachedFromAPolicyAreBoundByTheRule() throws Exception {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        FunctionRegistry probe = Mockito.spy(registry);
        List<String> lookups = new ArrayList<>();
        Mockito.doAnswer(invocation -> {
            String name = invocation.getArgument(1);
            if (PY_MARK.equalsIgnoreCase(name)) {
                lookups.add((FunctionLookupScope.current() == null ? "no scope" : "scope")
                        + (FunctionLookupScope.readerPrivilegeApplies() ? ", privilege test" : ", no privilege test"));
            }
            return invocation.callRealMethod();
        }).when(probe).findUdfBuilder(Mockito.any(), Mockito.anyString());
        Deencapsulation.setField(Env.getCurrentEnv(), "functionRegistry", probe);
        try {
            Assertions.assertEquals(ImmutableSet.of("no scope, privilege test"),
                    lookupsOf(lookups, "select " + DB + "." + WRAP + "(id) as own from " + TBL),
                    "the lookups of an alias function's body outside a policy changed");
            Set<String> viewOutside = lookupsOf(lookups, "select m from " + REGION_MARKS);
            Assertions.assertFalse(viewOutside.isEmpty(), "the view's body made no lookup of " + PY_MARK);

            createRowPolicy("p_alias_lookup", TBL, "RESTRICTIVE", WRAP + "(id) = 1");
            try {
                Assertions.assertEquals(ImmutableSet.of("no scope, no privilege test"),
                        lookupsOf(lookups, "select id from " + TBL),
                        "the body of an alias function that a policy calls is not bound by the policy's rule");
            } finally {
                dropRowPolicy("p_alias_lookup", TBL);
            }
            createRowPolicy("p_view_lookup", TBL, "RESTRICTIVE",
                    "region IN (SELECT region FROM " + REGION_MARKS + ")");
            try {
                Assertions.assertEquals(viewOutside, lookupsOf(lookups, "select id from " + TBL),
                        "a view's body that a policy reads does not bind by its own rule");
            } finally {
                dropRowPolicy("p_view_lookup", TBL);
            }
        } finally {
            Deencapsulation.setField(Env.getCurrentEnv(), "functionRegistry", registry);
        }
    }

    /**
     * A qualified name in the body of an alias function is looked up with no privilege test of the reading account
     * only while a policy's expression calls it: with no scope open, and inside a view's body, the body binds by
     * its own rule.
     */
    @Test
    public void testQualifiedNameInAnAliasBodyIsFoundWithoutTheReadersPrivilegeOnlyInsideAPolicy() throws Exception {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        connectContext.setThreadLocalInfo();
        createStatementCtx("SELECT 1");
        List<FunctionBuilder> wrap = registry.findUdfBuilder(DB, WRAP);
        Assertions.assertEquals(1, wrap.size());
        List<Expression> arguments = ImmutableList.of(new IntegerLiteral(1));
        useUser(TABLE_READER);
        try {
            String outside = bindFailure(wrap.get(0), arguments);
            Assertions.assertTrue(outside.contains(PY_MARK), "not a failure of the alias function's body: " + outside);
            try (FunctionLookupScope scope = FunctionLookupScope.open(DB)) {
                Expression body = wrap.get(0).build(WRAP, arguments).first;
                Assertions.assertTrue(body.anyMatch(PolicyFunctionResolutionTest::isPyMark),
                        "inside a policy the alias function's body is not bound: " + body);
                try (FunctionLookupScope.Suspension view = FunctionLookupScope.suspend()) {
                    Assertions.assertEquals(outside, bindFailure(wrap.get(0), arguments),
                            "an alias function's body inside a view's body does not bind by its own rule");
                }
                Assertions.assertSame(scope, FunctionLookupScope.current());
            }
        } finally {
            useUser("root");
        }
    }

    /**
     * Under a lookup scope the lookup of a qualified name in the body of an alias function does not depend on the
     * reading account's privilege, in nested alias functions too, and the lookup of an unqualified name there is
     * unchanged: closing a nested suspension keeps that, closing the outer one puts the scope back. With no scope
     * open, inside a view's body and for another statement, an alias function's body binds by its own rule.
     */
    @Test
    public void testAliasBodySuspensionsNestAndBelongToTheirStatement() throws Exception {
        FunctionRegistry registry = Env.getCurrentEnv().getFunctionRegistry();
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        StatementContext statement = createStatementCtx("SELECT 1");
        List<?> homeHelper = registry.findUdfBuilder(DB, "zz_helper");
        Assertions.assertFalse(homeHelper.isEmpty());
        useUser(TABLE_READER);
        connectContext.setDatabase(DB);
        try {
            List<?> outside = registry.findUdfBuilder(DB, "zz_helper");
            List<?> outsideUnqualified = registry.findUdfBuilder(null, "zz_helper");
            Assertions.assertTrue(outside.isEmpty(),
                    "with no scope open a database was searched without the reading account's SELECT on it");
            Assertions.assertTrue(outsideUnqualified.isEmpty(),
                    "with no scope open a database was searched without the reading account's SELECT on it");
            try (FunctionLookupScope.Suspension alias = FunctionLookupScope.suspendForAliasBody()) {
                Assertions.assertEquals(outside, registry.findUdfBuilder(DB, "zz_helper"),
                        "an alias function's body with no scope open does not bind by its own rule");
            }
            try (FunctionLookupScope scope = FunctionLookupScope.open(DB)) {
                try (FunctionLookupScope.Suspension outer = FunctionLookupScope.suspendForAliasBody()) {
                    Assertions.assertNull(FunctionLookupScope.current(), "an alias function's body has the scope");
                    Assertions.assertEquals(homeHelper, registry.findUdfBuilder(DB, "zz_helper"));
                    Assertions.assertEquals(outsideUnqualified, registry.findUdfBuilder(null, "zz_helper"),
                            "the lookup of an unqualified name in an alias function's body changed");
                    try (FunctionLookupScope.Suspension inner = FunctionLookupScope.suspendForAliasBody()) {
                        Assertions.assertEquals(homeHelper, registry.findUdfBuilder(DB, "zz_helper"));
                        Assertions.assertEquals(outsideUnqualified, registry.findUdfBuilder(null, "zz_helper"),
                                "an unqualified name in an alias function's body is not looked up as outside a"
                                        + " policy");
                    }
                    Assertions.assertEquals(homeHelper, registry.findUdfBuilder(DB, "zz_helper"),
                            "closing a nested alias function's suspension ended the rule of the policy");
                    createStatementCtx("SELECT 2");
                    try {
                        Assertions.assertEquals(outside, registry.findUdfBuilder(DB, "zz_helper"),
                                "another statement was bound by the rule of the policy");
                    } finally {
                        connectContext.setStatementContext(statement);
                    }
                    Assertions.assertEquals(homeHelper, registry.findUdfBuilder(DB, "zz_helper"));
                }
                Assertions.assertSame(scope, FunctionLookupScope.current(), "the suspended scope is not back");
                try (FunctionLookupScope.Suspension view = FunctionLookupScope.suspend()) {
                    try (FunctionLookupScope.Suspension alias = FunctionLookupScope.suspendForAliasBody()) {
                        Assertions.assertEquals(outside, registry.findUdfBuilder(DB, "zz_helper"),
                                "an alias function's body inside a view's body does not bind by its own rule");
                    }
                }
                Assertions.assertSame(scope, FunctionLookupScope.current(), "the suspended scope is not back");
            }
            Assertions.assertNull(FunctionLookupScope.current(), "a closed scope stayed on the thread");
            Assertions.assertTrue(FunctionLookupScope.readerPrivilegeApplies(),
                    "the rule of a closed policy stayed on the thread");
        } finally {
            useUser("root");
            connectContext.setDatabase(dbBefore);
        }
    }

    /** What a case checks on the plan of one session. */
    @FunctionalInterface
    private interface SessionCheck {
        void check(Plan plan, String currentDb, boolean preferUdf);
    }

    /** Analyzes {@code sql} in four sessions - two current databases, the variable off and on. */
    private void inEverySession(String sql, SessionCheck check) throws Exception {
        inEverySession(USER, sql, check);
    }

    /** Analyzes {@code sql} as {@code user} in four sessions - two current databases, the variable off and on. */
    private void inEverySession(String user, String sql, SessionCheck check) throws Exception {
        for (String currentDb : new String[] {DB, OTHER_DB}) {
            for (boolean preferUdf : new boolean[] {false, true}) {
                check.check(analyzeInSession(user, sql, currentDb, preferUdf), currentDb, preferUdf);
            }
        }
    }

    private void createRowPolicy(String name, String table, String type, String predicate) throws Exception {
        createRowPolicy(name, table, type, predicate, USER);
    }

    private void createRowPolicy(String name, String table, String type, String predicate, String user)
            throws Exception {
        createPolicy("CREATE ROW POLICY " + name + " ON " + table + " AS " + type + " TO " + user
                + " USING (" + predicate + ")");
    }

    private void dropRowPolicy(String name, String table) throws Exception {
        dropPolicy("DROP ROW POLICY " + name + " ON internal." + table);
    }

    /** Analyzes {@code sql} as {@code user}, in {@code currentDb}, with the variable as given. */
    private Plan analyzeInSession(String user, String sql, String currentDb, boolean preferUdf) throws Exception {
        boolean preferBefore = connectContext.getSessionVariable().preferUdfOverBuiltin;
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        useUser(user);
        connectContext.setDatabase(currentDb);
        connectContext.getSessionVariable().preferUdfOverBuiltin = preferUdf;
        try {
            Plan plan = PlanChecker.from(connectContext).analyze(sql).getPlan();
            Assertions.assertNull(FunctionLookupScope.current(), "analysis left a function lookup scope open");
            Assertions.assertFalse(plan.anyMatch(node -> ((Plan) node).getExpressions().stream()
                            .anyMatch(e -> e.containsType(PolicyExpressionScope.class))),
                    "a policy's lookup scope node is still in the plan after analysis: " + plan.treeString());
            return plan;
        } finally {
            connectContext.getSessionVariable().preferUdfOverBuiltin = preferBefore;
            connectContext.setDatabase(dbBefore);
            useUser("root");
        }
    }

    /** The lookups recorded in {@code lookups} while {@code sql} is analyzed as USER. */
    private Set<String> lookupsOf(List<String> lookups, String sql) throws Exception {
        lookups.clear();
        analyzeInSession(USER, sql, DB, false);
        return ImmutableSet.copyOf(lookups);
    }

    /** The message of the root cause of the failure of {@code builder} to build a call of WRAP. */
    private static String bindFailure(FunctionBuilder builder, List<Expression> arguments) {
        RuntimeException failure = Assertions.assertThrows(RuntimeException.class,
                () -> builder.build(WRAP, arguments));
        return Throwables.getRootCause(failure).getMessage();
    }

    private static boolean isPyMark(Object expression) {
        return expression instanceof PythonUdf && DB.equals(((PythonUdf) expression).getDbName());
    }

    /** The statement's own call, select item {@code own}, is resolved with the session. */
    private static void assertOwnCallFollowsSession(Plan plan, String mark, boolean userFunction) {
        Expression own = selectItem(plan, "own");
        Assertions.assertEquals(userFunction, own.toSql().contains(mark),
                "the statement's own call was not resolved with the session: " + own.toSql());
    }

    private static void assertPolicyCallsBuiltinLower(Plan plan, int atLeast) {
        List<Expression> conjuncts = filterConjuncts(plan);
        long builtins = 0;
        for (Expression conjunct : conjuncts) {
            builtins += conjunct.collectToList(Lower.class::isInstance).size();
        }
        Assertions.assertTrue(builtins >= atLeast,
                "expected at least " + atLeast + " built-in lower in the policy, found " + builtins + ": "
                        + conjuncts);
        assertNoneContains(conjuncts, OTHER_LOWER);
    }

    private static void assertNoneContains(List<Expression> conjuncts, String mark) {
        for (Expression conjunct : conjuncts) {
            Assertions.assertFalse(conjunct.toSql().contains(mark),
                    "a function of another scope was resolved inside the policy: " + conjunct.toSql());
        }
    }

    private static List<Expression> filterConjuncts(Plan plan) {
        List<Expression> conjuncts = new ArrayList<>();
        for (Object node : plan.<Plan>collectToList(LogicalFilter.class::isInstance)) {
            conjuncts.addAll(((LogicalFilter<?>) node).getConjuncts());
        }
        Assertions.assertFalse(conjuncts.isEmpty(), "no policy reached the plan: " + plan.treeString());
        return conjuncts;
    }

    /** The conjuncts of every filter in {@code plan} and in the plans of the subqueries it holds. */
    private static List<Expression> allFilterConjuncts(Plan plan) {
        List<Expression> conjuncts = new ArrayList<>();
        for (Plan node : allNodes(plan)) {
            if (node instanceof LogicalFilter) {
                conjuncts.addAll(((LogicalFilter<?>) node).getConjuncts());
            }
        }
        Assertions.assertFalse(conjuncts.isEmpty(), "no filter reached the plan: " + plan.treeString());
        return conjuncts;
    }

    /** Every node of {@code plan} and of the plans of the subqueries its expressions hold. */
    private static List<Plan> allNodes(Plan plan) {
        List<Plan> nodes = new ArrayList<>();
        for (Object node : plan.<Plan>collectToList(Plan.class::isInstance)) {
            nodes.add((Plan) node);
            for (Expression expression : ((Plan) node).getExpressions()) {
                for (Object subquery : expression.collectToList(SubqueryExpr.class::isInstance)) {
                    nodes.addAll(allNodes(((SubqueryExpr) subquery).getQueryPlan()));
                }
            }
        }
        return nodes;
    }

    private static Expression selectItem(Plan plan, String name) {
        for (Object node : plan.<Plan>collectToList(LogicalProject.class::isInstance)) {
            for (NamedExpression output : ((LogicalProject<?>) node).getProjects()) {
                if (output instanceof Alias && output.getName().equalsIgnoreCase(name)) {
                    return output.child(0);
                }
            }
        }
        throw new AssertionError("no select item named " + name + " in " + plan.treeString());
    }
}
