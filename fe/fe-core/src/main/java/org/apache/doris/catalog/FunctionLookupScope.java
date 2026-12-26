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

package org.apache.doris.catalog;

import org.apache.doris.nereids.StatementContext;
import org.apache.doris.qe.ConnectContext;

import javax.annotation.Nullable;

/**
 * How {@link FunctionRegistry} resolves a function name while the expression of a data policy - a row filter or a
 * data mask - is bound.
 *
 * <p>A policy's expression is stored as text and bound again with every statement that reads the table. So that a
 * policy means one thing, its function names are resolved the same way in every session. While a scope is open
 * for the statement planned on the thread, for an unqualified name:
 * <ul>
 * <li>the built-in function of the name is used if there is one;</li>
 * <li>otherwise a user function of the name is looked up in the scope's database - the database of the table the
 *     policy is on - and then among the global functions. Whether the scope's database is searched does not
 *     depend on any privilege of the account that reads the table.</li>
 * </ul>
 * The session variable {@code prefer_udf_over_builtin} and the session's current database are not consulted. A
 * qualified name ({@code db.fn(...)}) is looked up in the database it names and then among the global functions,
 * with no privilege test of the reading account either.
 *
 * <p>A scope belongs to the statement that opened it: a statement planned on the same thread under a statement
 * context of its own sees no scope. A scope covers the policy's own text: the body of a view or of an alias
 * function that the policy's expression reaches binds by its own rule, with the scope suspended
 * ({@link #suspend()}, {@link #suspendForAliasBody()}); in the body of an alias function, nested alias functions
 * included, a qualified name is looked up with no privilege test of the reading account, as in the policy's own text.
 *
 * <p>Scopes nest - a policy's subquery may read a table that has a policy of its own - and closing one restores
 * the scope it was opened inside. Open one only with try-with-resources.
 */
public final class FunctionLookupScope implements AutoCloseable {
    private static final ThreadLocal<FunctionLookupScope> CURRENT = new ThreadLocal<>();
    // The scope suspended for the body of an alias function that its policy's expression calls, or null.
    private static final ThreadLocal<FunctionLookupScope> ALIAS_BODY_OF = new ThreadLocal<>();

    @Nullable
    private final String database;
    // The statement planned on the thread when the scope was opened: the only one the scope answers for.
    @Nullable
    private final StatementContext statement;
    @Nullable
    private final FunctionLookupScope enclosing;
    private boolean closed;

    private FunctionLookupScope(@Nullable String database, @Nullable StatementContext statement,
            @Nullable FunctionLookupScope enclosing) {
        this.database = database;
        this.statement = statement;
        this.enclosing = enclosing;
    }

    /**
     * Opens a scope on this thread for the statement planned on it.
     *
     * @param database the database whose user functions an unqualified name may name, or null when only the
     *         global user functions may be named (a policy on a table outside the internal catalog)
     */
    public static FunctionLookupScope open(@Nullable String database) {
        FunctionLookupScope scope = new FunctionLookupScope(database, plannedStatement(), CURRENT.get());
        CURRENT.set(scope);
        return scope;
    }

    /**
     * The innermost scope open on this thread, or null when none is or when it was opened for another statement
     * than the one planned on the thread now.
     */
    @Nullable
    public static FunctionLookupScope current() {
        FunctionLookupScope scope = CURRENT.get();
        return scope != null && scope.statement == plannedStatement() ? scope : null;
    }

    /**
     * Suspends the scope open on this thread until the returned suspension is closed, for the body of a view: a
     * view's body binds by its own rule. Use it only with try-with-resources.
     */
    public static Suspension suspend() {
        Suspension suspension = new Suspension(CURRENT.get(), ALIAS_BODY_OF.get());
        CURRENT.remove();
        ALIAS_BODY_OF.remove();
        return suspension;
    }

    /**
     * Suspends the scope open on this thread until the returned suspension is closed, for the body of an alias
     * function: the body is bound with the scope suspended, and for the statement that opened the scope the lookup
     * of a qualified name still does not depend on a privilege of the reading account, also in nested alias
     * functions. Use it only with try-with-resources.
     */
    public static Suspension suspendForAliasBody() {
        Suspension suspension = new Suspension(CURRENT.get(), ALIAS_BODY_OF.get());
        if (CURRENT.get() != null) {
            ALIAS_BODY_OF.set(CURRENT.get());
        }
        CURRENT.remove();
        return suspension;
    }

    /**
     * Whether the lookup of a qualified name on this thread may depend on a privilege of the account that reads the
     * table: not while a policy's expression is bound for the statement planned on the thread, the bodies of the
     * alias functions it calls included.
     */
    public static boolean readerPrivilegeApplies() {
        if (current() != null) {
            return false;
        }
        FunctionLookupScope aliasBodyOf = ALIAS_BODY_OF.get();
        return aliasBodyOf == null || aliasBodyOf.statement != plannedStatement();
    }

    @Nullable
    private static StatementContext plannedStatement() {
        ConnectContext context = ConnectContext.get();
        return context == null ? null : context.getStatementContext();
    }

    /** The database an unqualified user function is looked up in, or null for the global functions only. */
    @Nullable
    public String getDatabase() {
        return database;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (enclosing == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(enclosing);
        }
    }

    /**
     * A scope suspended by {@link #suspend()} or {@link #suspendForAliasBody()}; closing it puts back the scope and
     * the alias-body state that were current when it was opened.
     */
    public static final class Suspension implements AutoCloseable {
        @Nullable
        private final FunctionLookupScope suspended;
        @Nullable
        private final FunctionLookupScope aliasBodyOf;

        private Suspension(@Nullable FunctionLookupScope suspended, @Nullable FunctionLookupScope aliasBodyOf) {
            this.suspended = suspended;
            this.aliasBodyOf = aliasBodyOf;
        }

        @Override
        public void close() {
            if (suspended == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(suspended);
            }
            if (aliasBodyOf == null) {
                ALIAS_BODY_OF.remove();
            } else {
                ALIAS_BODY_OF.set(aliasBodyOf);
            }
        }
    }
}
