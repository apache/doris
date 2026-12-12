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

import java.util.List;
import java.util.Locale;

/**
 * How Doris tells column names apart, the way Spark does: two names are the same when they are equal ignoring case
 * and their {@link Locale#ROOT} lower cases are equal too. So {@code Σ} and {@code σ} are one name while {@code ς}
 * is another, and the JVM's default locale never matters (under tr-TR, {@code "ID".toLowerCase()} is {@code ıd}).
 *
 * <p>Equality ignoring case alone also takes {@code ς} for {@code σ} and {@code ı} for {@code i}, so a file whose
 * columns were {@code Σ} and {@code ς} showed two columns that no name could pick out. A name that is the same as
 * no column still resolves ignoring case, the way every name did before, so a spelling that found a column still
 * finds one; only where a name took several such columns, which was an ambiguity or was left to their order, it now
 * finds the one it names.
 *
 * <p>A schema checked by this rule refuses two columns whose {@link #key keys} are equal: a little stricter than
 * {@link #same}, it leaves any name the same as at most one of its columns.
 */
public final class ColumnNames {

    private ColumnNames() {
    }

    /** What the names of two columns a schema could not hold together share: the {@link Locale#ROOT} lower case. */
    public static String key(String name) {
        return name.toLowerCase(Locale.ROOT);
    }

    /** Whether two names are the same column name. */
    public static boolean same(String name, String otherName) {
        return name.equals(otherName) || (name.equalsIgnoreCase(otherName) && key(name).equals(key(otherName)));
    }

    /**
     * The column {@code name} refers to: the one whose name is the same, or else the first one whose name is equal to
     * it ignoring case; null when there is neither.
     */
    public static Column find(List<Column> columns, String name) {
        Column equalIgnoringCase = null;
        for (Column column : columns) {
            if (!column.getName().equalsIgnoreCase(name)) {
                continue;
            }
            if (same(column.getName(), name)) {
                return column;
            }
            if (equalIgnoringCase == null) {
                equalIgnoringCase = column;
            }
        }
        return equalIgnoringCase;
    }
}
