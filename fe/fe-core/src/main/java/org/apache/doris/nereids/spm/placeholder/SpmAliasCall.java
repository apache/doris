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

package org.apache.doris.nereids.spm.placeholder;

import org.apache.doris.nereids.spm.builder.SPMPlan2SQLBuilder;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNullable;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;

import com.google.common.base.Preconditions;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/** An opaque, typed ALIAS invocation, present only in the SPM capture plan. */
public final class SpmAliasCall extends Expression implements AlwaysNullable {
    private final long id;
    private final String database;
    private final String name;
    private final DataType type;
    private final List<Optional<DataType>> argumentTargets;

    /** Constructs a capture-only invocation with the actual binding result type. */
    public SpmAliasCall(long id, String database, String name, DataType type,
            List<Expression> arguments, List<Optional<DataType>> argumentTargets) {
        super(arguments);
        Preconditions.checkArgument(arguments.size() == argumentTargets.size());
        this.id = id;
        this.database = database;
        this.name = name;
        this.type = type;
        this.argumentTargets = List.copyOf(argumentTargets);
    }

    public long getId() {
        return id;
    }

    public List<Optional<DataType>> getArgumentTargets() {
        return argumentTargets;
    }

    public String qualifiedName() {
        return (database == null || database.isEmpty() ? "" : SPMPlan2SQLBuilder.quoteIdentifier(database) + ".")
                + SPMPlan2SQLBuilder.quoteIdentifier(name);
    }

    @Override
    public DataType getDataType() {
        return type;
    }

    @Override
    public boolean foldable() {
        return false;
    }

    @Override
    public boolean isConstant() {
        return false;
    }

    @Override
    public Expression withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == arity());
        return new SpmAliasCall(id, database, name, type, children, argumentTargets);
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visit(this, context);
    }

    @Override
    public String computeToSql() {
        return qualifiedName() + "(" + children().stream().map(Expression::toSql).collect(Collectors.joining(", "))
                + ")";
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof SpmAliasCall)) {
            return false;
        }
        SpmAliasCall call = (SpmAliasCall) other;
        return id == call.id && Objects.equals(database, call.database) && name.equals(call.name)
                && type.equals(call.type) && children().equals(call.children())
                && argumentTargets.equals(call.argumentTargets);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, database, name, type, children(), argumentTargets);
    }
}
