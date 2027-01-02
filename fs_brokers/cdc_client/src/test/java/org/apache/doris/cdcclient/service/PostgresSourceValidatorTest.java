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

package org.apache.doris.cdcclient.service;

import org.apache.doris.job.cdc.DataSourceConfigKeys;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class PostgresSourceValidatorTest {
    @Test
    void creationFlagOnlyControlsDefaultActiveSlotConflict() throws Exception {
        Connection connection = connection(false, List.of(), true);
        assertDoesNotThrow(() -> PostgresSourceValidator.validate(connection, Map.of(), "1", "public", List.of("table"), false));
        assertThrows(IllegalArgumentException.class,
                () -> PostgresSourceValidator.validate(connection, Map.of(), "1", "public", List.of("table"), true));
        assertDoesNotThrow(() -> PostgresSourceValidator.validate(connection(false, List.of(), null), Map.of(), "1", "public", List.of("table"), true));
    }

    @Test
    void userResourcesAreCheckedOnEveryInspection() {
        for (boolean create : new boolean[] {false, true}) {
            assertThrows(IllegalArgumentException.class,
                    () -> PostgresSourceValidator.validate(connection(false, List.of(), false), Map.of(
                            DataSourceConfigKeys.PUBLICATION_NAME, "user_pub"), "1", "public", List.of("table"), create));
            assertThrows(IllegalArgumentException.class,
                    () -> PostgresSourceValidator.validate(connection(false, List.of(), null), Map.of(
                            DataSourceConfigKeys.SLOT_NAME, "user_slot"), "1", "public", List.of("table"), create));
        }
    }

    @Test
    void publicationCoverageDoesNotConfuseDottedIdentifiers() throws Exception {
        assertThrows(IllegalArgumentException.class,
                () -> PostgresSourceValidator.validate(connection(true, List.of(List.of("a", "b.c")), false),
                        Map.of(), "1", "a.b", List.of("c"), false));
        assertDoesNotThrow(() -> PostgresSourceValidator.validate(connection(true, List.of(List.of("a.b", "c")), false),
                Map.of(), "1", "a.b", List.of("c"), false));
    }

    @Test
    void tableChangesOnlyExtendOwnedPublicationsAndAreIdempotent() throws Exception {
        String owned = DataSourceConfigKeys.defaultPublicationName("1");
        for (String publication : List.of("custom_pub", owned, DataSourceConfigKeys.LEGACY_PUBLICATION_NAME)) {
            boolean userProvided = !owned.equals(publication);
            Map<String, String> properties = publication.equals(DataSourceConfigKeys.LEGACY_PUBLICATION_NAME)
                    ? Map.of() : Map.of(DataSourceConfigKeys.PUBLICATION_NAME, publication);
            List<String> statements = new ArrayList<>();
            Connection connection = connection(true, List.of(List.of("public", "retained")), false, statements);
            if (userProvided) {
                assertThrows(IllegalArgumentException.class, () -> PostgresSourceValidator.ensurePublicationCoversTables(
                        connection, properties, "1", "public", List.of("retained", "added")));
                assertTrue(statements.isEmpty());
            } else {
                PostgresSourceValidator.ensurePublicationCoversTables(
                        connection, properties, "1", "public", List.of("retained", "added"));
                assertEquals(List.of("ALTER PUBLICATION \"" + publication + "\" ADD TABLE \"public\".\"added\""), statements);
            }
            int updates = statements.size();
            Connection covered = connection(true,
                    List.of(List.of("public", "retained"), List.of("public", "added")), false, statements);
            PostgresSourceValidator.ensurePublicationCoversTables(
                    covered, properties, "1", "public", List.of("retained", "added"));
            assertEquals(updates, statements.size());
            assertThrows(IllegalArgumentException.class, () -> PostgresSourceValidator.ensurePublicationCoversTables(
                    connection(false, List.of(), null), properties, "1", "public", List.of("added")));
        }
    }

    private static Connection connection(boolean publication, List<List<Object>> covered, Boolean active) {
        return connection(publication, covered, active, new ArrayList<>());
    }

    private static Connection connection(boolean publication, List<List<Object>> covered,
            Boolean active, List<String> statements) {
        return proxy(Connection.class, (method, args) -> {
            if (method.equals("createStatement")) {
                return proxy(Statement.class, (statementMethod, statementArgs) -> {
                    if (statementMethod.equals("execute")) {
                        statements.add((String) statementArgs[0]);
                        return false;
                    }
                    return null;
                });
            }
            if (method.equals("prepareStatement")) {
                String sql = (String) args[0];
                List<List<Object>> rows;
                if (sql.contains("pg_publication_tables")) {
                    rows = covered;
                } else if (sql.contains("pg_publication")) {
                    rows = publication ? List.of(List.of(1)) : List.of();
                } else if (sql.contains("pg_replication_slots")) {
                    rows = active == null ? List.of() : List.of(List.of(active));
                } else {
                    throw new AssertionError("Unexpected source query: " + sql);
                }
                return proxy(PreparedStatement.class, (statementMethod, statementArgs) -> {
                    if (statementMethod.equals("executeQuery")) {
                        AtomicInteger index = new AtomicInteger(-1);
                        return proxy(ResultSet.class, (resultMethod, resultArgs) -> {
                            if (resultMethod.equals("next")) {
                                return index.incrementAndGet() < rows.size();
                            }
                            if (resultMethod.equals("getBoolean") || resultMethod.equals("getString")) {
                                return rows.get(index.get()).get((Integer) resultArgs[0] - 1);
                            }
                            return null;
                        });
                    }
                    return null;
                });
            }
            return null;
        });
    }

    private interface Call {
        Object invoke(String method, Object[] args) throws Exception;
    }

    private static <T> T proxy(Class<T> type, Call call) {
        return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[] {type},
                (object, method, args) -> call.invoke(method.getName(), args)));
    }
}
