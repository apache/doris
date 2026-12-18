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

package org.apache.doris.cdcclient.utils;

import org.apache.doris.cdcclient.source.factory.DataSource;
import org.apache.doris.cdcclient.source.schema.CdcSourceColumn;
import org.apache.doris.cdcclient.source.parse.mysql.CustomMySqlAntlrDdlParser;

import io.debezium.relational.Column;
import io.debezium.relational.Table;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.sql.Types;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CdcTypeMapperTest {
    @ParameterizedTest
    @CsvSource({
        "int2,-1,-1,'SMALLINT'",
        "smallserial,-1,-1,'SMALLINT'",
        "int4,-1,-1,'INT'",
        "serial,-1,-1,'INT'",
        "int8,-1,-1,'BIGINT'",
        "bigserial,-1,-1,'BIGINT'",
        "float4,-1,-1,'FLOAT'",
        "float8,-1,-1,'DOUBLE'",
        "bool,-1,-1,'BOOLEAN'",
        "bit,1,-1,'BOOLEAN'",
        "bit,8,-1,'STRING'",
        "bit,64,-1,'STRING'",
        "numeric,0,-1,'STRING'",
        "numeric,-1,-1,'STRING'",
        "numeric,10,2,'DECIMAL(10,2)'",
        "numeric,5,0,'DECIMAL(5,0)'",
        "numeric,50,4,'STRING'",
        "numeric,100,-1,'STRING'",
        "bpchar,10,-1,'CHAR(30)'",
        "bpchar,1,-1,'CHAR(3)'",
        "bpchar,100,-1,'VARCHAR(300)'",
        "bpchar,256,-1,'VARCHAR(768)'",
        "bpchar,30000,-1,'STRING'",
        "varchar,50,-1,'STRING'",
        "varchar,-1,-1,'STRING'",
        "text,-1,-1,'STRING'",
        "date,-1,-1,'DATE'",
        "timestamp,-1,-1,'DATETIME(6)'",
        "timestamptz,-1,-1,'DATETIME(6)'",
        "timestamp,-1,7,'DATETIME(6)'",
        "timestamp,-1,3,'DATETIME(3)'",
        "timestamptz,-1,0,'DATETIME(0)'",
        "timestamp,-1,6,'DATETIME(6)'",
        "time,-1,-1,'STRING'",
        "timetz,-1,-1,'STRING'",
        "interval,-1,-1,'STRING'",
        "json,-1,-1,'JSON'",
        "jsonb,-1,-1,'JSON'",
        "inet,-1,-1,'STRING'",
        "cidr,-1,-1,'STRING'",
        "macaddr,-1,-1,'STRING'",
        "uuid,-1,-1,'STRING'",
        "bytea,-1,-1,'STRING'",
        "varbit,-1,-1,'STRING'",
        "macaddr8,-1,-1,'STRING'",
        "xml,-1,-1,'STRING'",
        "hstore,-1,-1,'STRING'",
        "point,-1,-1,'STRING'",
        "line,-1,-1,'STRING'",
        "lseg,-1,-1,'STRING'",
        "box,-1,-1,'STRING'",
        "path,-1,-1,'STRING'",
        "polygon,-1,-1,'STRING'",
        "circle,-1,-1,'STRING'",
        "_int2,-1,-1,'ARRAY<SMALLINT>'",
        "_int4,-1,-1,'ARRAY<INT>'",
        "_int8,-1,-1,'ARRAY<BIGINT>'",
        "_float4,-1,-1,'ARRAY<FLOAT>'",
        "_float8,-1,-1,'ARRAY<DOUBLE>'",
        "_bool,-1,-1,'ARRAY<BOOLEAN>'",
        "_varchar,-1,-1,'ARRAY<STRING>'",
        "_text,-1,-1,'ARRAY<STRING>'",
        "_timestamp,-1,-1,'ARRAY<DATETIME(6)>'",
        "_timestamptz,-1,-1,'ARRAY<DATETIME(6)>'",
        "_uuid,-1,-1,'ARRAY<STRING>'",
        "_date,-1,-1,'ARRAY<DATE>'",
        "_json,-1,-1,'ARRAY<STRING>'",
        "_jsonb,-1,-1,'ARRAY<STRING>'",
        "_numeric,0,-1,'ARRAY<STRING>'",
        "_numeric,-1,-1,'ARRAY<STRING>'",
        "_numeric,50,4,'ARRAY<STRING>'",
        "INT4,-1,-1,'INT'",
        "INT8,-1,-1,'BIGINT'",
        "BOOL,-1,-1,'BOOLEAN'",
        "FLOAT4,-1,-1,'FLOAT'",
        "JSON,-1,-1,'JSON'",
        "TEXT,-1,-1,'STRING'",
        "numeric,4,-2,'STRING'",
        "numeric,2,4,'STRING'",
        "_bpchar,10,-1,'ARRAY<STRING>'",
        "numeric,4,2046,'STRING'"
    })
    void postgresTypes(String type, int length, int scale, String expected) {
        assertEquals(expected, postgres(type, length, scale));
    }

    @ParameterizedTest
    @CsvSource({
        "TINYINT,-1,-1,'TINYINT'",
        "TINYINT UNSIGNED,-1,-1,'SMALLINT'",
        "SMALLINT UNSIGNED,-1,-1,'INT'",
        "INT UNSIGNED,-1,-1,'BIGINT'",
        "BIGINT UNSIGNED,-1,-1,'LARGEINT'",
        "DECIMAL,20,6,'DECIMAL(20,6)'",
        "DECIMAL UNSIGNED,20,6,'DECIMAL(21,6)'",
        "DECIMAL,65,30,'STRING'",
        "DATETIME,-1,6,'DATETIME(6)'",
        "DATETIME,6,-1,'DATETIME(6)'",
        "TIMESTAMP,6,-1,'DATETIME(6)'",
        "TIMESTAMP,-1,-1,'DATETIME(0)'",
        "DATETIME,-1,-1,'DATETIME(0)'",
        "CHAR,8,-1,'CHAR(24)'",
        "CHAR,100,-1,'VARCHAR(300)'",
        "VARCHAR,30,-1,'VARCHAR(90)'",
        "VARCHAR,30000,-1,'STRING'",
        "JSON,-1,-1,'JSON'",
        "ENUM,1,-1,'STRING'",
        "SET,3,-1,'STRING'",
        "BLOB,-1,-1,'STRING'",
        "MEDIUMINT UNSIGNED,8,0,'INT'",
        "CHAR,85,0,'CHAR(255)'",
        "CHAR,86,0,'VARCHAR(258)'",
        "VARCHAR,21844,0,'VARCHAR(65532)'",
        "VARCHAR,21845,0,'STRING'",
        "VARCHAR,2147483647,0,'STRING'",
        "DECIMAL UNSIGNED,37,0,'DECIMAL(38,0)'",
        "DECIMAL UNSIGNED,38,0,'STRING'",
        "DECIMAL,1,1,'DECIMAL(1,1)'",
        "DECIMAL,38,38,'DECIMAL(38,38)'",
        "DECIMAL,39,0,'STRING'"
    })
    void mysqlTypes(String type, int length, int scale, String expected) {
        assertEquals(expected, mysql(type, length, scale));
    }

    @Test
    void unsupportedTypesAndInvalidDecimalsAreRejected() {
        for (String type : new String[] {"unsupported", "custom_type", "user_defined_enum"}) {
            assertThrows(IllegalArgumentException.class, () -> postgres(type, -1, -1));
        }
        for (String type : new String[] {"_bit", "_bytea", "_interval", "_varbit", "_xml", "_point"}) {
            assertThrows(CdcTypeMapper.UnsupportedTypeException.class, () -> postgres(type, 1, -1));
        }
        assertThrows(IllegalArgumentException.class, () -> mysql("DECIMAL", 0, 0));
        assertThrows(IllegalArgumentException.class, () -> mysql("DECIMAL", 5, 6));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        CdcTypeMapper.POSTGRES.map(
                                CdcSourceColumn.builder()
                                        .name("matrix")
                                        .nativeType("_int4")
                                        .arrayDimensions(2)
                                        .build(),
                                false));
    }

    @Test
    void primaryKeyStringsUseBoundedVarchar() {
        var metadata =
                org.apache.doris.cdcclient.source.schema.CdcSourceColumn.builder()
                        .name("key")
                        .nativeType("uuid")
                        .build();
        assertEquals(
                "VARCHAR(65533)",
                CdcTypeMapper.forSource(
                                org.apache.doris.cdcclient.source.factory.DataSource.POSTGRES)
                        .map(metadata, true));
    }

    @ParameterizedTest
    @CsvSource({
        "INT1,TINYINT",
        "INT1 UNSIGNED,SMALLINT",
        "MIDDLEINT,INT",
        "MIDDLEINT UNSIGNED,INT",
        "INT1 ZEROFILL,SMALLINT",
        "INT ZEROFILL,BIGINT",
        "BIGINT ZEROFILL,LARGEINT",
        "CHARACTER,CHAR(30)",
        "CHARACTER VARYING,VARCHAR(30)",
        "NCHAR VARYING,VARCHAR(30)",
        "NATIONAL CHAR,CHAR(30)",
        "NATIONAL CHARACTER,CHAR(30)",
        "NATIONAL VARCHAR,VARCHAR(30)",
        "NATIONAL CHAR VARYING,VARCHAR(30)",
        "NATIONAL CHARACTER VARYING,VARCHAR(30)",
        "NCHAR VARCHAR,VARCHAR(30)",
        "LONG,STRING",
        "LONG VARCHAR,STRING",
        "LONG VARBINARY,STRING"
    })
    void mysqlAliasesUseCanonicalMapping(String alias, String expected) {
        for (DataSource source : new DataSource[] {DataSource.MYSQL, DataSource.OCEANBASE}) {
            Column column = Column.editor().name("added").type(alias).length(10).create();
            CdcTypeMapper mapper = CdcTypeMapper.forSource(source);
            CdcSourceColumn metadata = SchemaChangeHelper.sourceColumn(source, column);
            assertEquals(expected, mapper.map(metadata, false));
            assertEquals(
                    expected,
                    SchemaChangeHelper.addColumn(mapper, "target_table", metadata)
                            .getColumn()
                            .getDorisType());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "INT1,TINYINT",
        "INT1 UNSIGNED,SMALLINT",
        "MIDDLEINT,INT",
        "MIDDLEINT UNSIGNED,INT",
        "INT1(3) ZEROFILL,SMALLINT",
        "INT ZEROFILL,BIGINT",
        "BIGINT ZEROFILL,LARGEINT",
        "CHARACTER(10),CHAR(30)",
        "CHARACTER VARYING(10),VARCHAR(30)",
        "NCHAR VARYING(10),VARCHAR(30)",
        "LONG,STRING",
        "LONG VARCHAR,STRING",
        "LONG VARBINARY,STRING"
    })
    void mysqlAddedAliasesUseParsedMetadata(String definition, String expected) {
        TableId id = new TableId("db1", null, "t1");
        Tables tables = new Tables();
        tables.overwriteTable(
                Table.editor()
                        .tableId(id)
                        .addColumn(
                                Column.editor()
                                        .name("id")
                                        .type("INT")
                                        .jdbcType(Types.INTEGER)
                                        .create())
                        .setPrimaryKeyNames("id")
                        .create());
        CustomMySqlAntlrDdlParser parser = new CustomMySqlAntlrDdlParser();
        parser.setCurrentDatabase("db1");
        parser.parse("ALTER TABLE t1 ADD COLUMN added " + definition, tables);

        Column column = parser.getAndClearParsedChanges().get(0).getColumn();
        CdcSourceColumn metadata = SchemaChangeHelper.sourceColumn(DataSource.MYSQL, column);
        assertEquals(
                expected,
                SchemaChangeHelper.addColumn(CdcTypeMapper.MYSQL, "target_table", metadata)
                        .getColumn()
                        .getDorisType());
    }

    @Test
    void sharedFeTypeFixtureComesFromTheMapper() throws Exception {
        var columns = new java.util.ArrayList<org.apache.doris.job.cdc.CdcColumn>();
        String[] names = {
            "decimal",
            "time",
            "characters",
            "uuid",
            "int_array",
            "json",
            "json_array",
            "jsonb_array"
        };
        String[] nativeTypes = {
            "numeric", "timestamp", "bpchar", "uuid", "_int4", "jsonb", "_json", "_jsonb"
        };
        Integer[] lengths = {20, null, 85, null, null, null, null, null};
        Integer[] scales = {6, 6, null, null, null, null, null, null};
        String[] expected = {
            "DECIMAL(20,6)",
            "DATETIME(6)",
            "CHAR(255)",
            "STRING",
            "ARRAY<INT>",
            "JSON",
            "ARRAY<STRING>",
            "ARRAY<STRING>"
        };
        for (int i = 0; i < names.length; i++) {
            var metadata =
                    org.apache.doris.cdcclient.source.schema.CdcSourceColumn.builder()
                            .name(names[i])
                            .nativeType(nativeTypes[i])
                            .precision(lengths[i])
                            .length(lengths[i])
                            .scale(scales[i])
                            .arrayDimensions(nativeTypes[i].startsWith("_") ? 1 : null)
                            .build();
            String type =
                    CdcTypeMapper.forSource(
                                    org.apache.doris.cdcclient.source.factory.DataSource.POSTGRES)
                            .map(metadata, false);
            assertEquals(expected[i], type);
            columns.add(
                    new org.apache.doris.job.cdc.CdcColumn(
                            names[i], nativeTypes[i], type, true, "comment"));
        }
        var table = new org.apache.doris.job.cdc.CdcTableSchema();
        table.setDatabaseName("database");
        table.setSchemaName("public");
        table.setTableName("source.table");
        table.setColumns(columns);
        table.setPrimaryKeys(java.util.List.of("uuid"));
        table.setMappingErrors(java.util.Collections.emptyMap());
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        String output = System.getProperty("contract.schemas.output");
        if (output != null) {
            java.nio.file.Files.writeString(
                    java.nio.file.Path.of(output), mapper.writeValueAsString(table));
        } else {
            try (var fixture =
                    getClass().getResourceAsStream("/source-type-contract/doris-columns.json")) {
                assertEquals(mapper.valueToTree(table), mapper.readTree(fixture));
            }
        }
    }

    private String postgres(String type, int length, int scale) {
        return CdcTypeMapper.POSTGRES.map(
                CdcSourceColumn.builder()
                        .name("column")
                        .nativeType(type)
                        .length(length)
                        .precision(length)
                        .scale(scale)
                        .arrayDimensions(type.startsWith("_") ? 1 : null)
                        .build(),
                false);
    }

    private String mysql(String type, int precision, int scale) {
        return CdcTypeMapper.MYSQL.map(
                CdcSourceColumn.builder()
                        .name("column")
                        .nativeType(type)
                        .length(precision)
                        .precision(precision)
                        .scale(scale)
                        .build(),
                false);
    }
}
