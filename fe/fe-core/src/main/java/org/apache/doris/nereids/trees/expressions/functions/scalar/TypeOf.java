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

package org.apache.doris.nereids.trees.expressions.functions.scalar;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.nereids.rules.expression.rules.RewriteTypeOf;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.AlwaysNotNullable;
import org.apache.doris.nereids.trees.expressions.functions.CustomSignature;
import org.apache.doris.nereids.trees.expressions.shape.UnaryExpression;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.AggStateType;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.BooleanType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateType;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.DoubleType;
import org.apache.doris.nereids.types.FloatType;
import org.apache.doris.nereids.types.GeographyType;
import org.apache.doris.nereids.types.GeometryType;
import org.apache.doris.nereids.types.HllType;
import org.apache.doris.nereids.types.IPv4Type;
import org.apache.doris.nereids.types.IPv6Type;
import org.apache.doris.nereids.types.IntegerType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.types.LargeIntType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.QuantileStateType;
import org.apache.doris.nereids.types.SmallIntType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TimeStampNsType;
import org.apache.doris.nereids.types.TimeStampTzType;
import org.apache.doris.nereids.types.TimeV2Type;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarBinaryType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.VariantType;

import com.google.common.base.Preconditions;

import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/** ScalarFunction 'typeof', returning the static type of its argument. */
public class TypeOf extends ScalarFunction
        implements UnaryExpression, CustomSignature, AlwaysNotNullable {

    public TypeOf(Expression arg) {
        super("typeof", arg);
    }

    private TypeOf(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    @Override
    public TypeOf withChildren(List<Expression> children) {
        Preconditions.checkArgument(children.size() == 1);
        return new TypeOf(getFunctionParams(children));
    }

    @Override
    public FunctionSignature customSignature() {
        return FunctionSignature.ret(StringType.INSTANCE).args(child().getDataType());
    }

    @Override
    public FunctionSignature computeSignature(FunctionSignature signature) {
        // Bind directly to the analyzed argument type without decimal/time precision promotion
        // or legacy date upgrading, so typeof reports the argument's exact static type.
        return signature;
    }

    @Override
    public DataType getDataType() {
        return StringType.INSTANCE;
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        if (!child().hasUnbound()) {
            RewriteTypeOf.validateCasts(child());
        }
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitTypeOf(this, context);
    }

    /** Return the static type name for a Nereids type, following Presto/Trino conventions. */
    public static String typeName(DataType type) {
        if (type instanceof NullType) {
            return "unknown";
        } else if (type instanceof BooleanType) {
            return "boolean";
        } else if (type instanceof TinyIntType) {
            return "tinyint";
        } else if (type instanceof SmallIntType) {
            return "smallint";
        } else if (type instanceof IntegerType) {
            return "integer";
        } else if (type instanceof BigIntType) {
            return "bigint";
        } else if (type instanceof LargeIntType) {
            return "largeint";
        } else if (type instanceof FloatType) {
            return "real";
        } else if (type instanceof DoubleType) {
            return "double";
        } else if (type instanceof StringType) {
            return "varchar";
        } else if (type instanceof VarcharType) {
            VarcharType varchar = (VarcharType) type;
            return varchar.isWildcardVarchar() || varchar.getLen() < 0
                    ? "varchar" : "varchar(" + varchar.getLen() + ")";
        } else if (type instanceof CharType) {
            return ((CharType) type).getLen() >= 0
                    ? "char(" + ((CharType) type).getLen() + ")" : "char";
        } else if (type instanceof DecimalV2Type) {
            DecimalV2Type decimal = (DecimalV2Type) type;
            return "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
        } else if (type instanceof DecimalV3Type) {
            DecimalV3Type decimal = (DecimalV3Type) type;
            return "decimal(" + decimal.getPrecision() + "," + decimal.getScale() + ")";
        } else if (type instanceof DateType || type instanceof DateV2Type) {
            return "date";
        } else if (type instanceof DateTimeType) {
            return "timestamp(0)";
        } else if (type instanceof DateTimeV2Type) {
            int scale = ((DateTimeV2Type) type).getScale();
            return scale >= 0 ? "timestamp(" + scale + ")" : "timestamp";
        } else if (type instanceof TimeStampNsType) {
            return "timestamp(" + ((TimeStampNsType) type).getScale() + ")";
        } else if (type instanceof TimeStampTzType) {
            int scale = ((TimeStampTzType) type).getScale();
            return scale >= 0 ? "timestamp(" + scale + ") with time zone" : "timestamp with time zone";
        } else if (type instanceof TimeV2Type) {
            int scale = ((TimeV2Type) type).getScale();
            return scale >= 0 ? "time(" + scale + ")" : "time";
        } else if (type instanceof IPv4Type) {
            return "ipv4";
        } else if (type instanceof IPv6Type) {
            return "ipv6";
        } else if (type instanceof VarBinaryType) {
            return "varbinary";
        } else if (type instanceof JsonType) {
            return "json";
        } else if (type instanceof VariantType) {
            return "variant";
        } else if (type instanceof BitmapType) {
            return "bitmap";
        } else if (type instanceof HllType) {
            return "hll";
        } else if (type instanceof QuantileStateType) {
            return "quantile_state";
        } else if (type instanceof GeometryType) {
            return "geometry" + type.toCatalogDataType().toSql().substring("GEOMETRY".length());
        } else if (type instanceof GeographyType) {
            return "geography" + type.toCatalogDataType().toSql().substring("GEOGRAPHY".length());
        } else if (type instanceof AggStateType) {
            AggStateType aggState = (AggStateType) type;
            StringBuilder sb = new StringBuilder("agg_state<")
                    .append(aggState.getFunctionName())
                    .append("(");
            List<DataType> subTypes = aggState.getSubTypes();
            List<Boolean> subTypeNullables = aggState.getSubTypeNullables();
            for (int i = 0; i < subTypes.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(typeName(subTypes.get(i)));
                sb.append(Boolean.TRUE.equals(subTypeNullables.get(i)) ? " null" : " not null");
            }
            sb.append(")>");
            return sb.toString();
        } else if (type instanceof ArrayType) {
            return "array(" + typeName(((ArrayType) type).getItemType()) + ")";
        } else if (type instanceof MapType) {
            MapType map = (MapType) type;
            return "map(" + typeName(map.getKeyType()) + ", " + typeName(map.getValueType()) + ")";
        } else if (type instanceof StructType) {
            return "row(" + ((StructType) type).getFields().stream()
                    .map(field -> "\"" + field.getName().replace("\"", "\"\"") + "\" "
                            + typeName(field.getDataType()))
                    .collect(Collectors.joining(", ")) + ")";
        }
        return type.simpleString().toLowerCase(Locale.ROOT);
    }
}
