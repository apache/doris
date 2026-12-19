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

package org.apache.doris.connector.lance;

import org.apache.doris.connector.spi.ConnectorColumn;
import org.apache.doris.connector.spi.ConnectorType;

import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;

/** Native SHOW CREATE without catalog credentials or location-bearing storage options. */
final class LanceShowCreate {
    private LanceShowCreate() {
    }

    static String render(String database, String table, List<ConnectorColumn> columns,
            Map<String, String> properties) {
        StringJoiner fields = new StringJoiner(",\n");
        for (ConnectorColumn column : columns) {
            String definition = "  " + identifier(column.getName()) + " " + type(column.getType())
                    + (column.isSourceNullable() ? " NULL" : " NOT NULL");
            if (column.getComment() != null && !column.getComment().isEmpty()) {
                definition += " COMMENT " + literal(column.getComment());
            }
            fields.add(definition);
        }
        StringBuilder output = new StringBuilder("CREATE TABLE ").append(identifier(database)).append(".")
                .append(identifier(table)).append(" (\n").append(fields).append("\n) ENGINE=LANCE");
        Map<String, String> options = new TreeMap<>(properties);
        String comment = options.remove("comment");
        if (comment != null && !comment.isEmpty()) {
            output.append("\nCOMMENT ").append(literal(comment));
        }
        if (!options.isEmpty()) {
            StringJoiner entries = new StringJoiner(",\n");
            options.forEach((key, value) -> entries.add("  " + literal(key) + " = " + literal(value)));
            output.append("\nPROPERTIES (\n").append(entries).append("\n)");
        }
        return output.append(";").toString();
    }

    static String type(ConnectorType type) {
        switch (type.getTypeName()) {
            case "DATEV2":
                return "DATE";
            case "DATETIMEV2":
                return "DATETIME(" + Math.max(0, type.getPrecision()) + ")";
            case "TIMESTAMPTZ":
            case "TIMEV2":
                return (type.getTypeName().equals("TIMEV2") ? "TIME" : "TIMESTAMPTZ")
                        + "(" + Math.max(0, type.getPrecision()) + ")";
            case "DECIMALV3":
            case "DECIMAL32":
            case "DECIMAL64":
            case "DECIMAL128":
            case "DECIMAL256":
                return "DECIMAL(" + type.getPrecision() + ", " + type.getScale() + ")";
            case "JSONB":
                return "JSON";
            case "VARBINARY":
                return type.getPrecision() > 0 ? "VARBINARY(" + type.getPrecision() + ")" : "VARBINARY";
            case "ARRAY":
                return "ARRAY<" + type(type.getChildren().get(0)) + ">";
            case "MAP":
                return "MAP<" + type(type.getChildren().get(0)) + ", " + type(type.getChildren().get(1)) + ">";
            case "STRUCT":
                StringJoiner fields = new StringJoiner(", ");
                for (int i = 0; i < type.getChildren().size(); i++) {
                    // STRUCT annotations are part of the schema, just like top-level annotations.
                    String field = identifier(type.getFieldNames().get(i)) + ": " + type(type.getChildren().get(i))
                            + (type.isChildNullable(i) ? "" : " NOT NULL");
                    String comment = type.getChildComment(i);
                    if (comment != null && !comment.isEmpty()) {
                        field += " COMMENT " + literal(comment);
                    }
                    fields.add(field);
                }
                return "STRUCT<" + fields + ">";
            default:
                return type.getTypeName();
        }
    }

    private static String identifier(String value) {
        return "`" + value.replace("`", "``") + "`";
    }

    private static String literal(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"")
                .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t").replace("\0", "\\0") + "\"";
    }
}
