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

import javax.annotation.Nullable;

/**
 * How {@link FunctionRegistry} resolves an unqualified function name while the expression of a data policy - a
 * row filter or a data mask - is bound.
 *
 * <p>A policy's expression is stored as text and bound again with every statement that reads the table. So that a
 * policy means one thing, its function names are resolved the same way in every session. While a scope is open
 * on the thread:
 * <ul>
 * <li>the built-in function of the name is used if there is one;</li>
 * <li>otherwise a user function of the name is looked up in the scope's database - the database of the table the
 *     policy is on - and then among the global functions.</li>
 * </ul>
 * The session variable {@code prefer_udf_over_builtin} and the session's current database are not consulted. A
 * qualified name ({@code db.fn(...)}) is resolved as written, and so is everything bound while no scope is open.
 *
 * <p>Scopes nest - a policy's subquery may read a table that has a policy of its own - and closing one restores
 * the scope it was opened inside. Open one only with try-with-resources.
 */
public final class FunctionLookupScope implements AutoCloseable {
    private static final ThreadLocal<FunctionLookupScope> CURRENT = new ThreadLocal<>();

    @Nullable
    private final String database;
    @Nullable
    private final FunctionLookupScope enclosing;
    private boolean closed;

    private FunctionLookupScope(@Nullable String database, @Nullable FunctionLookupScope enclosing) {
        this.database = database;
        this.enclosing = enclosing;
    }

    /**
     * Opens a scope on this thread.
     *
     * @param database the database whose user functions an unqualified name may name, or null when only the
     *         global user functions may be named (a policy on a table outside the internal catalog)
     */
    public static FunctionLookupScope open(@Nullable String database) {
        FunctionLookupScope scope = new FunctionLookupScope(database, CURRENT.get());
        CURRENT.set(scope);
        return scope;
    }

    /** The innermost scope open on this thread, or null when none is. */
    @Nullable
    public static FunctionLookupScope current() {
        return CURRENT.get();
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
}
