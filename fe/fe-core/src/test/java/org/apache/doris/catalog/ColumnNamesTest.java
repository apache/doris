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

import org.apache.doris.datasource.ExternalTable;
import org.apache.doris.datasource.SchemaCacheValue;

import com.google.common.collect.ImmutableList;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Locale;
import java.util.Optional;

public class ColumnNamesTest {
    private static final Column ROW_ID = new Column("row_id", PrimitiveType.INT);
    private static final Column SIGMA = new Column("Σ", PrimitiveType.INT);
    // The final form of σ: equal to Σ ignoring case, yet its own lower case.
    private static final Column FINAL_SIGMA = new Column("ς", PrimitiveType.INT);
    // The dotless ı upper-cases to I, yet lower-cases to itself.
    private static final Column RED = new Column("kırmızı", PrimitiveType.INT);

    @Test
    public void namesAreTheSameWhenTheirRootLowerCasesAre() {
        Assertions.assertTrue(ColumnNames.same("Σ", "σ"));
        Assertions.assertTrue(ColumnNames.same("UserName", "username"));
        Assertions.assertFalse(ColumnNames.same("Σ", "ς"));
        Assertions.assertFalse(ColumnNames.same("σ", "ς"));
        Assertions.assertFalse(ColumnNames.same("KIRMIZI", "kırmızı"));
        Assertions.assertFalse(ColumnNames.same("id", "name"));
        Assertions.assertEquals("σ", ColumnNames.key("Σ"));
        Assertions.assertEquals("ς", ColumnNames.key("ς"));
    }

    @Test
    public void theDefaultLocaleDoesNotMatter() {
        Locale originalLocale = Locale.getDefault();
        try {
            Locale.setDefault(Locale.forLanguageTag("tr-TR"));
            // The default locale would lower-case ID to ıd and tell it from id.
            Assertions.assertEquals("ıd", "ID".toLowerCase());
            Assertions.assertEquals("id", ColumnNames.key("ID"));
            Assertions.assertTrue(ColumnNames.same("ID", "id"));
            IllegalArgumentException e = Assertions.assertThrows(IllegalArgumentException.class,
                    () -> new SchemaCacheValue(columns("id", "ID")).validateSchema());
            Assertions.assertTrue(e.getMessage().contains("Duplicate column name found: ID"), e.getMessage());
        } finally {
            Locale.setDefault(originalLocale);
        }
    }

    @Test
    public void findPrefersTheColumnOfTheSameName() {
        // Before, the first column equal to the name ignoring case was taken: ς for Σ here.
        List<Column> columns = ImmutableList.of(FINAL_SIGMA, SIGMA);
        Assertions.assertSame(SIGMA, ColumnNames.find(columns, "Σ"));
        Assertions.assertSame(SIGMA, ColumnNames.find(columns, "σ"));
        Assertions.assertSame(FINAL_SIGMA, ColumnNames.find(columns, "ς"));
        Assertions.assertNull(ColumnNames.find(columns, "s"));
    }

    @Test
    public void spellingThatFoundAColumnStillFindsIt() {
        // KIRMIZI is the same as no column, so it is still looked up ignoring case, as every name was before.
        Assertions.assertSame(RED, ColumnNames.find(ImmutableList.of(ROW_ID, RED), "KIRMIZI"));
        Assertions.assertSame(RED, table(ROW_ID, RED).getColumn("KIRMIZI"));
        Assertions.assertSame(RED, new SchemaTable(ImmutableList.of(ROW_ID, RED)).getColumn("KIRMIZI"));
    }

    @Test
    public void tableTellsSigmaFromFinalSigma() {
        // nameToColumn keys columns by CASE_INSENSITIVE_ORDER, so it keeps one entry for Σ and ς.
        Table table = table(ROW_ID, SIGMA, FINAL_SIGMA);
        Assertions.assertSame(SIGMA, table.getColumn("Σ"));
        Assertions.assertSame(SIGMA, table.getColumn("σ"));
        Assertions.assertSame(FINAL_SIGMA, table.getColumn("ς"));
        Assertions.assertSame(ROW_ID, table.getColumn("ROW_ID"));
        Assertions.assertNull(table.getColumn("s"));
    }

    @Test
    public void externalTableTellsSigmaFromFinalSigma() {
        ExternalTable table = new SchemaTable(ImmutableList.of(ROW_ID, FINAL_SIGMA, SIGMA));
        Assertions.assertSame(SIGMA, table.getColumn("Σ"));
        Assertions.assertSame(SIGMA, table.getColumn("σ"));
        Assertions.assertSame(FINAL_SIGMA, table.getColumn("ς"));
        Assertions.assertSame(ROW_ID, table.getColumn("Row_Id"));
        Assertions.assertNull(table.getColumn("s"));
    }

    @Test
    public void schemaValidationRefusesOnlyNamesAQueryCannotTellApart() {
        Assertions.assertDoesNotThrow(() -> new SchemaCacheValue(ImmutableList.of(ROW_ID, SIGMA, FINAL_SIGMA))
                .validateSchema());
        IllegalArgumentException sigma = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new SchemaCacheValue(columns("Σ", "σ")).validateSchema());
        Assertions.assertTrue(sigma.getMessage().contains("Duplicate column name found: σ"), sigma.getMessage());
        IllegalArgumentException id = Assertions.assertThrows(IllegalArgumentException.class,
                () -> new SchemaCacheValue(columns("id", "ID")).validateSchema());
        Assertions.assertTrue(id.getMessage().contains("Duplicate column name found: ID"), id.getMessage());
    }

    private static Table table(Column... columns) {
        return new FunctionGenTable(-1, "t", TableIf.TableType.TABLE_VALUED_FUNCTION, ImmutableList.copyOf(columns),
                null);
    }

    private static List<Column> columns(String... names) {
        ImmutableList.Builder<Column> columns = ImmutableList.builder();
        for (String name : names) {
            columns.add(new Column(name, PrimitiveType.INT));
        }
        return columns.build();
    }

    /** An external table whose schema is the given columns. */
    private static final class SchemaTable extends ExternalTable {
        private final List<Column> schema;

        private SchemaTable(List<Column> schema) {
            this.schema = schema;
        }

        @Override
        public Optional<SchemaCacheValue> getSchemaCacheValue() {
            return Optional.of(new SchemaCacheValue(schema));
        }
    }
}
