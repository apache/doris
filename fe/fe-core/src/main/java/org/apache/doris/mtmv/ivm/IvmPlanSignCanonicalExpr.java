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

package org.apache.doris.mtmv.ivm;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Canonical AST and deterministic pretty-print serializer used by {@link IvmPlanSignGenerator}.
 */
final class IvmPlanSignCanonicalExpr {

    static final String NODE_UNION_ALL = "UNION_ALL";

    private IvmPlanSignCanonicalExpr() {
    }

    static Node node(String name) {
        return new Node(name, false);
    }

    static Node leafNode(String name) {
        return new Node(name, true);
    }

    static ValueList list() {
        return new ValueList();
    }

    static ValueList stringList(List<String> items) {
        ValueList result = new ValueList();
        for (String item : items) {
            result.add(item);
        }
        return result;
    }

    static void appendIndent(StringBuilder builder, int indent) {
        for (int i = 0; i < indent; i++) {
            builder.append("  ");
        }
    }

    static void appendEscaped(StringBuilder builder, String value) {
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '\\':
                case '[':
                case ']':
                case '{':
                case '}':
                case ',':
                case '=':
                case ':':
                    builder.append('\\').append(c);
                    break;
                case '\n':
                    builder.append("\\n");
                    break;
                case '\r':
                    builder.append("\\r");
                    break;
                case '\t':
                    builder.append("\\t");
                    break;
                default:
                    builder.append(c);
                    break;
            }
        }
    }

    private static Value canonicalValue(Object value) {
        if (value instanceof Value) {
            return (Value) value;
        }
        return new Scalar(String.valueOf(value));
    }

    interface Value {
        void encodeTo(StringBuilder builder, Map<Node, String> sharedIds, boolean inlineRoot, int indent);

        void forEachChildNode(Consumer<Node> consumer);

        default boolean isMultiLine(Map<Node, String> sharedIds, boolean inlineRoot) {
            return false;
        }

        default String encoded() {
            StringBuilder builder = new StringBuilder();
            encodeTo(builder, Collections.emptyMap(), false, 0);
            return builder.toString();
        }
    }

    static final class Scalar implements Value {
        private final String value;

        private Scalar(String value) {
            this.value = value;
        }

        @Override
        public void encodeTo(StringBuilder builder, Map<Node, String> sharedIds, boolean inlineRoot, int indent) {
            appendEscaped(builder, value);
        }

        @Override
        public void forEachChildNode(Consumer<Node> consumer) {
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Scalar)) {
                return false;
            }
            return Objects.equals(value, ((Scalar) o).value);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(value);
        }
    }

    static final class ValueList implements Value {
        private final List<Value> values = new ArrayList<>();

        ValueList add(Object value) {
            values.add(canonicalValue(value));
            return this;
        }

        List<Value> getValues() {
            return values;
        }

        @Override
        public void encodeTo(StringBuilder builder, Map<Node, String> sharedIds, boolean inlineRoot, int indent) {
            builder.append('[');
            for (int i = 0; i < values.size(); i++) {
                if (i > 0) {
                    builder.append(", ");
                }
                values.get(i).encodeTo(builder, sharedIds, false, indent);
            }
            builder.append(']');
        }

        private boolean hasMultiLineElement(Map<Node, String> sharedIds) {
            for (Value value : values) {
                if (value.isMultiLine(sharedIds, false)) {
                    return true;
                }
            }
            return false;
        }

        private void encodeArgsTo(StringBuilder builder, Map<Node, String> sharedIds,
                int indent, boolean multiLine) {
            builder.append('(');
            if (!values.isEmpty()) {
                if (multiLine) {
                    for (int i = 0; i < values.size(); i++) {
                        if (i > 0) {
                            builder.append(',');
                        }
                        builder.append('\n');
                        appendIndent(builder, indent + 1);
                        values.get(i).encodeTo(builder, sharedIds, false, indent + 1);
                    }
                    builder.append('\n');
                    appendIndent(builder, indent);
                } else {
                    for (int i = 0; i < values.size(); i++) {
                        if (i > 0) {
                            builder.append(", ");
                        }
                        values.get(i).encodeTo(builder, sharedIds, false, indent);
                    }
                }
            }
            builder.append(')');
        }

        @Override
        public void forEachChildNode(Consumer<Node> consumer) {
            for (Value value : values) {
                if (value instanceof Node) {
                    consumer.accept((Node) value);
                } else {
                    value.forEachChildNode(consumer);
                }
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof ValueList)) {
                return false;
            }
            return Objects.equals(values, ((ValueList) o).values);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(values);
        }
    }

    static final class Node implements Value {
        private final String name;
        private final NodeKind kind;
        private final boolean isLeafExpr;
        private final List<Field> fields = new ArrayList<>();
        private int cachedHashCode;

        private Node(String name, boolean isLeafExpr) {
            this.name = name;
            this.kind = NodeKind.of(name);
            this.isLeafExpr = isLeafExpr;
        }

        Node field(String fieldName, Object value) {
            fields.add(new Field(fieldName, canonicalValue(value)));
            cachedHashCode = 0;
            return this;
        }

        String getName() {
            return name;
        }

        boolean isLeafExpr() {
            return isLeafExpr;
        }

        Value findField(String fieldName) {
            for (Field field : fields) {
                if (field.name.equals(fieldName)) {
                    return field.value;
                }
            }
            return null;
        }

        @Override
        public boolean isMultiLine(Map<Node, String> sharedIds, boolean inlineRoot) {
            if (!inlineRoot && sharedIds.containsKey(this)) {
                return false;
            }
            return kind.isMultiLine(this, sharedIds);
        }

        @Override
        public void encodeTo(StringBuilder builder, Map<Node, String> sharedIds, boolean inlineRoot, int indent) {
            if (!inlineRoot) {
                String sharedId = sharedIds.get(this);
                if (sharedId != null) {
                    builder.append("REF(").append(sharedId).append(')');
                    return;
                }
            }
            kind.encodeTo(this, builder, sharedIds, inlineRoot, indent);
        }

        @Override
        public void forEachChildNode(Consumer<Node> consumer) {
            for (Field field : fields) {
                if (field.value instanceof Node) {
                    consumer.accept((Node) field.value);
                } else {
                    field.value.forEachChildNode(consumer);
                }
            }
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Node)) {
                return false;
            }
            Node other = (Node) o;
            return isLeafExpr == other.isLeafExpr
                    && Objects.equals(name, other.name)
                    && Objects.equals(fields, other.fields);
        }

        @Override
        public int hashCode() {
            int h = cachedHashCode;
            if (h == 0) {
                h = Objects.hash(name, isLeafExpr, fields);
                cachedHashCode = h;
            }
            return h;
        }
    }

    private enum NodeKind {
        SLOT {
            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("SLOT(");
                Value identity = node.findField("identity");
                if (identity != null) {
                    identity.encodeTo(builder, sharedIds, false, indent);
                } else {
                    Value qualifier = node.findField("qualifier");
                    if (qualifier != null) {
                        qualifier.encodeTo(builder, sharedIds, false, indent);
                        builder.append('.');
                    }
                    node.findField("name").encodeTo(builder, sharedIds, false, indent);
                }
                Value subPath = node.findField("subPath");
                if (subPath != null) {
                    builder.append(", subPath=");
                    subPath.encodeTo(builder, sharedIds, false, indent);
                }
                builder.append(')');
            }
        },
        LITERAL {
            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("LITERAL[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append("](");
                node.findField("sql").encodeTo(builder, sharedIds, false, indent);
                builder.append(')');
            }
        },
        NULL {
            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("NULL(");
                node.findField("type").encodeTo(builder, sharedIds, false, indent);
                builder.append(')');
            }
        },
        CAST {
            @Override
            boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
                Value child = node.findField("child");
                return child != null && child.isMultiLine(sharedIds, false);
            }

            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                builder.append("CAST[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append("->");
                node.findField("targetType").encodeTo(builder, sharedIds, false, indent);
                builder.append("](");
                node.findField("child").encodeTo(builder, sharedIds, false, indent);
                builder.append(')');
            }
        },
        ROW_ID_HASH {
            @Override
            boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
                ValueList args = (ValueList) node.findField("args");
                return args != null && (args.values.size() > 1 || args.hasMultiLineElement(sharedIds));
            }

            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                ValueList args = (ValueList) node.findField("args");
                builder.append("ROW_ID_HASH");
                args.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        UNION_ALL {
            @Override
            boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
                return true;
            }

            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                ValueList arms = (ValueList) node.findField("arms");
                builder.append(NODE_UNION_ALL);
                arms.encodeArgsTo(builder, sharedIds, indent, true);
            }
        },
        FUNC {
            @Override
            boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
                Scalar fnName = (Scalar) node.findField("name");
                ValueList children = (ValueList) node.findField("children");
                if (children == null) {
                    return false;
                }
                return (fnName != null && "murmur_hash3_128".equals(fnName.value) && children.values.size() > 1)
                        || children.hasMultiLineElement(sharedIds);
            }

            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                ValueList children = (ValueList) node.findField("children");
                builder.append("FUNC[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append(",name=");
                node.findField("name").encodeTo(builder, sharedIds, false, indent);
                builder.append(']');
                children.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        AGG_FUNC {
            @Override
            boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
                ValueList children = (ValueList) node.findField("children");
                return children != null && children.hasMultiLineElement(sharedIds);
            }

            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                ValueList children = (ValueList) node.findField("children");
                builder.append("AGG_FUNC[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append(",name=");
                node.findField("name").encodeTo(builder, sharedIds, false, indent);
                builder.append(",distinct=");
                node.findField("distinct").encodeTo(builder, sharedIds, false, indent);
                builder.append(']');
                children.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        EXPR {
            @Override
            boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
                ValueList children = (ValueList) node.findField("children");
                return children != null && children.hasMultiLineElement(sharedIds);
            }

            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                ValueList children = (ValueList) node.findField("children");
                builder.append("EXPR[");
                node.findField("class").encodeTo(builder, sharedIds, false, indent);
                builder.append(']');
                children.encodeArgsTo(builder, sharedIds, indent, node.isMultiLine(sharedIds, inlineRoot));
            }
        },
        GENERIC {
            @Override
            void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                    boolean inlineRoot, int indent) {
                appendEscaped(builder, node.name);
                builder.append('[');
                for (int i = 0; i < node.fields.size(); i++) {
                    if (i > 0) {
                        builder.append(", ");
                    }
                    Field field = node.fields.get(i);
                    appendEscaped(builder, field.name);
                    builder.append('=');
                    field.value.encodeTo(builder, sharedIds, false, indent);
                }
                builder.append(']');
            }
        };

        private static final Map<String, NodeKind> BY_NAME = new HashMap<>();

        static {
            for (NodeKind kind : values()) {
                if (kind != GENERIC) {
                    BY_NAME.put(kind.name(), kind);
                }
            }
        }

        static NodeKind of(String name) {
            return BY_NAME.getOrDefault(name, GENERIC);
        }

        boolean isMultiLine(Node node, Map<Node, String> sharedIds) {
            return false;
        }

        abstract void encodeTo(Node node, StringBuilder builder, Map<Node, String> sharedIds,
                boolean inlineRoot, int indent);
    }

    private static final class Field {
        private final String name;
        private final Value value;

        private Field(String name, Value value) {
            this.name = name;
            this.value = value;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof Field)) {
                return false;
            }
            Field other = (Field) o;
            return Objects.equals(name, other.name) && Objects.equals(value, other.value);
        }

        @Override
        public int hashCode() {
            return Objects.hash(name, value);
        }
    }
}
