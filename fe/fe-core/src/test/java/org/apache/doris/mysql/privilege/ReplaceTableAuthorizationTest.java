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

package org.apache.doris.mysql.privilege;

import org.apache.doris.analysis.TablePattern;
import org.apache.doris.analysis.UserIdentity;
import org.apache.doris.catalog.Database;
import org.apache.doris.catalog.OlapTable;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

public class ReplaceTableAuthorizationTest {
    private static final UserIdentity USER = UserIdentity.createAnalyzedUserIdentWithIp("test_user", "%");

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    @ResourceLock(Resources.LOCALE)
    void testReplaceTableMatchesOnlyGrantEntriesForTheCatalogKey(int nameMode) throws Exception {
        Locale previousLocale = Locale.getDefault();
        Locale previousDisplayLocale = Locale.getDefault(Locale.Category.DISPLAY);
        Locale previousFormatLocale = Locale.getDefault(Locale.Category.FORMAT);
        int previousMode = GlobalVariable.lowerCaseTableNames;
        try {
            Locale.setDefault(Locale.forLanguageTag("tr"));
            GlobalVariable.lowerCaseTableNames = nameMode;
            String storedName = nameMode == 1 ? "ıtem" : "Item";
            String equivalentName = nameMode == 0 ? storedName : "ıtem";
            String otherName = "item";
            Database database = new Database(1L, "db");
            OlapTable table = Mockito.mock(OlapTable.class);
            Mockito.when(table.getId()).thenReturn(2L);
            Mockito.when(table.getName()).thenReturn(storedName);
            Assertions.assertTrue(database.registerTable(table));
            Assertions.assertSame(table, database.getTableNullable(equivalentName));
            Assertions.assertNull(database.getTableNullable(otherName));

            Role role = new Role("table_grants");
            TablePrivTable grants = role.getTablePrivTable();
            grants.addEntry(TablePrivEntry.create("internal", "db", otherName, PrivBitSet.of(Privilege.ALTER_PRIV)),
                    false, false);
            Auth nativeAuth = Mockito.spy(new Auth());
            Mockito.doReturn(Collections.singleton(role)).when(nativeAuth).getRolesByUserWithLdap(USER);
            AccessControllerManager manager = new AccessControllerManager(nativeAuth);
            ConnectContext ctx = Mockito.mock(ConnectContext.class);
            Mockito.when(ctx.getCurrentUserIdentity()).thenReturn(USER);

            Assertions.assertFalse(manager.checkReplaceTableAlterPriv(ctx, "db", storedName));
            grants.addEntry(TablePrivEntry.create("internal", "db", storedName, PrivBitSet.of(Privilege.SELECT_PRIV)),
                    false, false);
            grants.addEntry(TablePrivEntry.create("internal", "db", equivalentName,
                    PrivBitSet.of(Privilege.ALTER_PRIV)), false, false);
            Assertions.assertTrue(manager.checkReplaceTableAlterPriv(ctx, "db", storedName));
        } finally {
            GlobalVariable.lowerCaseTableNames = previousMode;
            Locale.setDefault(previousLocale);
            Locale.setDefault(Locale.Category.DISPLAY, previousDisplayLocale);
            Locale.setDefault(Locale.Category.FORMAT, previousFormatLocale);
        }
    }

    @Test
    void testReplaceTablePreservesHigherLevelGrants() throws Exception {
        List<TablePattern> patterns = Arrays.asList(new TablePattern("*", "*", "*"),
                new TablePattern("internal", "*", "*"), new TablePattern("internal", "db", "*"));
        Auth nativeAuth = Mockito.spy(new Auth());
        AccessControllerManager manager = new AccessControllerManager(nativeAuth);
        ConnectContext ctx = Mockito.mock(ConnectContext.class);
        Mockito.when(ctx.getCurrentUserIdentity()).thenReturn(USER);
        for (TablePattern pattern : patterns) {
            pattern.analyze();
            Role role = new Role("higher_scope", pattern, PrivBitSet.of(Privilege.ALTER_PRIV));
            Mockito.doReturn(Collections.singleton(role)).when(nativeAuth).getRolesByUserWithLdap(USER);
            Assertions.assertTrue(role.getTablePrivTable().isEmpty());
            Assertions.assertTrue(manager.checkReplaceTableAlterPriv(ctx, "db", "item"));
        }
    }
}
