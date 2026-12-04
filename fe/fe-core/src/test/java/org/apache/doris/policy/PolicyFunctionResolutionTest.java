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

import org.apache.doris.catalog.FunctionLookupScope;
import org.apache.doris.common.FeConstants;
import org.apache.doris.nereids.analyzer.PolicyExpressionScope;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Lower;
import org.apache.doris.nereids.trees.expressions.functions.scalar.Ltrim;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalFilter;
import org.apache.doris.nereids.trees.plans.logical.LogicalProject;
import org.apache.doris.nereids.util.PlanChecker;
import org.apache.doris.utframe.TestWithFeService;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * The function names in a row policy's predicate are resolved the same way in every session.
 *
 * <p>Inside a policy an unqualified name is the built-in function of that name if there is one, otherwise a user
 * function of the database of the table the policy is on, otherwise a global user function. The session variable
 * {@code prefer_udf_over_builtin} and the session's current database are not consulted. A qualified name is
 * resolved as written, and an expression outside a policy is resolved with the session, as before.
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
    private static final String USER = "policy_fn_user";

    // What each user function returns, so that a plan shows which function a call was resolved to.
    private static final String OTHER_LOWER = "zz_other_lower";
    private static final String GLOBAL_LTRIM = "zz_global_ltrim";
    private static final String HOME_HELPER = "zz_home_helper";
    private static final String OTHER_HELPER = "zz_other_helper";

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

        addUser(USER, true);
        // SELECT on both databases as a whole: the registry looks for user functions in a database only for an
        // account that holds SELECT on the database itself.
        grantPriv("GRANT SELECT_PRIV ON internal." + DB + ".* TO '" + USER + "'@'%'");
        grantPriv("GRANT SELECT_PRIV ON internal." + OTHER_DB + ".* TO '" + USER + "'@'%'");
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

    /** What a case checks on the plan of one session. */
    @FunctionalInterface
    private interface SessionCheck {
        void check(Plan plan, String currentDb, boolean preferUdf);
    }

    /** Analyzes {@code sql} in four sessions - two current databases, the variable off and on. */
    private void inEverySession(String sql, SessionCheck check) throws Exception {
        for (String currentDb : new String[] {DB, OTHER_DB}) {
            for (boolean preferUdf : new boolean[] {false, true}) {
                check.check(analyzeInSession(sql, currentDb, preferUdf), currentDb, preferUdf);
            }
        }
    }

    private void createRowPolicy(String name, String table, String type, String predicate) throws Exception {
        createPolicy("CREATE ROW POLICY " + name + " ON " + table + " AS " + type + " TO " + USER
                + " USING (" + predicate + ")");
    }

    private void dropRowPolicy(String name, String table) throws Exception {
        dropPolicy("DROP ROW POLICY " + name + " ON internal." + table);
    }

    /** Analyzes {@code sql} as the policies' user, in {@code currentDb}, with the variable as given. */
    private Plan analyzeInSession(String sql, String currentDb, boolean preferUdf) throws Exception {
        boolean preferBefore = connectContext.getSessionVariable().preferUdfOverBuiltin;
        String dbBefore = connectContext.getDatabase();
        connectContext.setThreadLocalInfo();
        useUser(USER);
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
