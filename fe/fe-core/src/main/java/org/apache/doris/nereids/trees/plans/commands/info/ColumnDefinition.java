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

package org.apache.doris.nereids.trees.plans.commands.info;

import org.apache.doris.analysis.ColumnDef;
import org.apache.doris.analysis.ColumnNullableType;
import org.apache.doris.analysis.DefaultValueExprDef;
import org.apache.doris.catalog.AggregateType;
import org.apache.doris.catalog.Column;
import org.apache.doris.catalog.KeysType;
import org.apache.doris.common.CaseSensibility;
import org.apache.doris.common.Config;
import org.apache.doris.common.FeNameFormat;
import org.apache.doris.common.util.PropertyAnalyzer;
import org.apache.doris.common.util.SqlUtils;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.literal.TimeStampNsLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.BigIntType;
import org.apache.doris.nereids.types.BitmapType;
import org.apache.doris.nereids.types.CharType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StringType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.TinyIntType;
import org.apache.doris.nereids.types.VarcharType;
import org.apache.doris.nereids.types.coercion.CharacterType;
import org.apache.doris.nereids.util.SqlLiteralUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.ConnectContextUtil;
import org.apache.doris.qe.SessionVariable;
import org.apache.doris.thrift.TCompressionType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * column definition
 * TODO: complex types will not work, we will support them later.
 */
public class ColumnDefinition {
    private final String name;
    private DataType type;
    private boolean isKey;
    private AggregateType aggType;
    private boolean isNullable;
    // Distinguishes an explicit NULL/NOT NULL clause from the parser's default nullability.
    private final boolean nullableSpecified;
    private Optional<DefaultValue> defaultValue;
    private Optional<DefaultValue> onUpdateDefaultValue = Optional.empty();
    private final String comment;
    // Distinguishes an explicit COMMENT '' clause from an omitted COMMENT clause.
    private final boolean commentSpecified;
    private final boolean isVisible;
    private boolean aggTypeImplicit = false;
    private long autoIncInitValue = -1;
    private int clusterKeyId = -1;
    private Optional<GeneratedColumnDesc> generatedColumnDesc = Optional.empty();
    private Set<String> generatedColumnsThatReferToThis = new HashSet<>();
    // if add hidden column, must set enableAddHiddenColumn true
    private boolean enableAddHiddenColumn = false;
    // per-column generic compression override; null / -1 means "inherit codec default"
    private TCompressionType compressionType = null;
    private int compressionLevel = -1;

    public ColumnDefinition(String name, DataType type, boolean isKey, AggregateType aggType, boolean isNullable,
            Optional<DefaultValue> defaultValue, String comment) {
        this(name, type, isKey, aggType, isNullable, defaultValue, comment, true);
    }

    public ColumnDefinition(String name, DataType type, boolean isKey, AggregateType aggType,
            ColumnNullableType nullableType, long autoIncInitValue, Optional<DefaultValue> defaultValue,
            Optional<DefaultValue> onUpdateDefaultValue, String comment,
            Optional<GeneratedColumnDesc> generatedColumnDesc) {
        this(name, type, isKey, aggType, nullableType, autoIncInitValue, defaultValue, onUpdateDefaultValue,
                comment, comment != null && !comment.isEmpty(), true, generatedColumnDesc);
    }

    /**
     * constructor
     */
    public ColumnDefinition(String name, DataType type, boolean isKey, AggregateType aggType, boolean isNullable,
            Optional<DefaultValue> defaultValue, String comment, boolean isVisible) {
        this.name = name;
        this.type = type;
        this.isKey = isKey;
        this.aggType = aggType;
        this.isNullable = isNullable;
        this.nullableSpecified = true;
        this.defaultValue = defaultValue;
        this.comment = comment;
        this.commentSpecified = comment != null && !comment.isEmpty();
        this.isVisible = isVisible;
    }

    /**
     * constructor
     */
    private ColumnDefinition(String name, DataType type, boolean isKey, AggregateType aggType,
            boolean isNullable, long autoIncInitValue, Optional<DefaultValue> defaultValue,
            Optional<DefaultValue> onUpdateDefaultValue, String comment, boolean isVisible) {
        this.name = name;
        this.type = type;
        this.isKey = isKey;
        this.aggType = aggType;
        this.isNullable = isNullable;
        this.nullableSpecified = true;
        this.autoIncInitValue = autoIncInitValue;
        this.defaultValue = defaultValue;
        this.onUpdateDefaultValue = onUpdateDefaultValue;
        this.comment = comment;
        this.commentSpecified = comment != null && !comment.isEmpty();
        this.isVisible = isVisible;
    }

    /**
     * constructor
     */
    public ColumnDefinition(String name, DataType type, boolean isKey, AggregateType aggType,
            ColumnNullableType nullableType, long autoIncInitValue, Optional<DefaultValue> defaultValue,
            Optional<DefaultValue> onUpdateDefaultValue, String comment, boolean isVisible,
            Optional<GeneratedColumnDesc> generatedColumnDesc) {
        this(name, type, isKey, aggType, nullableType, autoIncInitValue, defaultValue, onUpdateDefaultValue,
                comment, comment != null && !comment.isEmpty(), isVisible, generatedColumnDesc);
    }

    /**
     * constructor
     */
    public ColumnDefinition(String name, DataType type, boolean isKey, AggregateType aggType,
            ColumnNullableType nullableType, long autoIncInitValue, Optional<DefaultValue> defaultValue,
            Optional<DefaultValue> onUpdateDefaultValue, String comment, boolean commentSpecified,
            boolean isVisible,
            Optional<GeneratedColumnDesc> generatedColumnDesc) {
        this.name = name;
        this.type = type;
        this.isKey = isKey;
        this.aggType = aggType;
        this.isNullable = nullableType.getNullable(type.toCatalogDataType().getPrimitiveType());
        this.nullableSpecified = nullableType == ColumnNullableType.NULLABLE
                || nullableType == ColumnNullableType.NOT_NULLABLE;
        this.autoIncInitValue = autoIncInitValue;
        this.defaultValue = defaultValue;
        this.onUpdateDefaultValue = onUpdateDefaultValue;
        this.comment = comment;
        this.commentSpecified = commentSpecified;
        this.isVisible = isVisible;
        this.generatedColumnDesc = generatedColumnDesc;
    }

    public ColumnDefinition(String name, DataType type, boolean isNullable) {
        this(name, type, false, null, isNullable, Optional.empty(), "");
    }

    public ColumnDefinition(String name, DataType type, boolean isNullable, String comment) {
        this(name, type, false, null, isNullable, Optional.empty(), comment);
    }

    /** Parsed per-column compression spec. level == -1 means "codec default". */
    public static class CompressionSpec {
        public final TCompressionType type;
        public final int level;

        public CompressionSpec(TCompressionType type, int level) {
            this.type = type;
            this.level = level;
        }
    }

    /** Parse and validate a per-column COMPRESSION 'algo[:level]' spec. */
    public static CompressionSpec parseCompressionSpec(String spec) throws org.apache.doris.common.AnalysisException {
        if (spec == null || spec.trim().isEmpty()) {
            throw new org.apache.doris.common.AnalysisException("empty compression spec");
        }
        String[] parts = spec.trim().split(":", 2);
        String algo = parts[0].trim();
        TCompressionType type = PropertyAnalyzer.stringToCompressionType(algo);
        int level = -1;
        if (parts.length == 2) {
            String levelStr = parts[1].trim();
            int parsed;
            try {
                parsed = Integer.parseInt(levelStr);
            } catch (NumberFormatException e) {
                throw new org.apache.doris.common.AnalysisException("invalid compression level: " + levelStr);
            }
            switch (type) {
                case ZSTD:
                    if (parsed < 1 || parsed > 22) {
                        throw new org.apache.doris.common.AnalysisException(
                                "ZSTD compression level must be in [1, 22], got " + parsed);
                    }
                    break;
                case LZ4HC:
                    if (parsed < 1 || parsed > 12) {
                        throw new org.apache.doris.common.AnalysisException(
                                "LZ4HC compression level must be in [1, 12], got " + parsed);
                    }
                    break;
                default:
                    throw new org.apache.doris.common.AnalysisException(
                            "compression level is only supported for ZSTD and LZ4HC, not " + algo);
            }
            level = parsed;
        }
        return new CompressionSpec(type, level);
    }

    /** Called by the parser to attach a COMPRESSION clause. */
    public void setCompressionSpec(String spec) throws org.apache.doris.common.AnalysisException {
        CompressionSpec parsed = parseCompressionSpec(spec);
        this.compressionType = parsed.type;
        this.compressionLevel = parsed.level;
    }

    public TCompressionType getCompressionType() {
        return compressionType;
    }

    public int getCompressionLevel() {
        return compressionLevel;
    }

    public String getName() {
        return name;
    }

    public DataType getType() {
        return type;
    }

    public AggregateType getAggType() {
        return aggType;
    }

    public void setAggType(AggregateType aggType) {
        this.aggType = aggType;
    }

    public boolean isNullable() {
        return isNullable;
    }

    public boolean isKey() {
        return isKey;
    }

    public void setIsKey(boolean isKey) {
        this.isKey = isKey;
    }

    public void setClusterKeyId(int clusterKeyId) {
        this.clusterKeyId = clusterKeyId;
    }

    public boolean hasDefaultValue() {
        return defaultValue.isPresent();
    }

    public boolean hasOnUpdateDefaultValue() {
        return onUpdateDefaultValue.isPresent();
    }

    public boolean hasUuidDefaultValue() {
        return defaultValue.map(DefaultValue::isUuidFunction).orElse(false);
    }

    /**
     * Returns the column's default value as the catalog-level string (the same value the translated
     * {@link org.apache.doris.catalog.Column#getDefaultValue()} carries), or {@code null} when the column
     * has no default. Exposed so {@code CreateTableInfoToConnectorRequestConverter} can thread it onto
     * {@code ConnectorColumn.defaultValue} for connectors (Hive) that build metastore default constraints
     * and gate DDL on per-column defaults; connectors that ignore create-time defaults (iceberg/paimon/
     * maxcompute) are unaffected.
     */
    public String getDefaultValueString() {
        return defaultValue.map(DefaultValue::getValue).orElse(null);
    }

    public boolean isVisible() {
        return isVisible;
    }

    public void setGeneratedColumnsThatReferToThis(Set<String> generatedColumnsThatReferToThis) {
        this.generatedColumnsThatReferToThis = generatedColumnsThatReferToThis;
    }

    public String getComment() {
        return getComment(false);
    }

    public String getComment(boolean escapeQuota) {
        String comment = this.comment == null ? "" : this.comment;
        if (!escapeQuota) {
            return comment;
        }
        return SqlUtils.escapeQuota(comment);
    }

    public boolean isCommentSpecified() {
        return commentSpecified;
    }

    /**
     * toSql
     */
    public String toSql() {
        return toSql("`" + name + "`", true);
    }

    /**
     * Convert this column definition to schema-change SQL with a caller-provided column name.
     * Unlike {@link #toSql()}, this overload emits COMMENT only when it was explicitly specified.
     */
    public String toSql(String columnNameSql) {
        return toSql(columnNameSql, commentSpecified);
    }

    private String toSql(String columnNameSql, boolean includeComment) {
        StringBuilder sb = new StringBuilder();
        sb.append(columnNameSql).append(" ");
        sb.append(type.toSql()).append(" ");

        if (aggType != null && aggType != AggregateType.NONE) {
            sb.append(aggType.name()).append(" ");
        }

        if (nullableSpecified) {
            if (!isNullable) {
                sb.append("NOT NULL ");
            } else {
                sb.append("NULL ");
            }
        }

        if (autoIncInitValue != -1) {
            sb.append("AUTO_INCREMENT ");
            sb.append("(");
            sb.append(autoIncInitValue);
            sb.append(")");
        }

        if (defaultValue.isPresent()) {
            String value = defaultValue.get().getValue();
            if (value != null) {
                DefaultValueExprDef exprDef = defaultValue.get().getDefaultValueExprDef();
                if (!type.isBitmapType() && !type.isHllType()) {
                    if (exprDef != null) {
                        sb.append("DEFAULT ").append(value).append(" ");
                    } else {
                        sb.append("DEFAULT ").append("\"").append(SqlUtils.escapeQuota(value)).append("\"")
                                .append(" ");
                    }
                } else if (type.isBitmapType()) {
                    sb.append("DEFAULT ").append(exprDef.getExprName()).append(" ");
                }
            } else {
                sb.append("DEFAULT ").append("NULL").append(" ");
            }
        }
        if (includeComment) {
            sb.append("COMMENT ").append(SqlLiteralUtils.quoteStringLiteral(getComment()));
        }
        if (compressionType != null) {
            String algo = compressionType.name().toLowerCase();
            if (compressionLevel > 0) {
                sb.append(" COMPRESSION \"").append(algo).append(":").append(compressionLevel).append("\"");
            } else {
                sb.append(" COMPRESSION \"").append(algo).append("\"");
            }
        }

        return sb.toString();
    }

    private boolean isAggregateTableOnlyType() {
        return type.isHllType() || type.isQuantileStateType() || type.isAggStateType();
    }

    private DataType updateCharacterTypeLength(DataType dataType) {
        if (dataType instanceof ArrayType) {
            return ArrayType.of(updateCharacterTypeLength(((ArrayType) dataType).getItemType()));
        } else if (dataType instanceof MapType) {
            DataType keyType = updateCharacterTypeLength(((MapType) dataType).getKeyType());
            DataType valueType = updateCharacterTypeLength(((MapType) dataType).getValueType());
            return MapType.of(keyType, valueType);
        } else if (dataType instanceof StructType) {
            List<StructField> structFields = ((StructType) dataType).getFields().stream()
                    .map(sf -> sf.withDataType(updateCharacterTypeLength(sf.getDataType())))
                    .collect(ImmutableList.toImmutableList());
            return new StructType(structFields);
        } else {
            if (dataType.isStringLikeType() && !((CharacterType) dataType).isLengthSet()) {
                if (dataType instanceof CharType) {
                    return new CharType(1);
                } else if (dataType instanceof VarcharType) {
                    return new VarcharType(VarcharType.MAX_VARCHAR_LENGTH);
                }
            }
            return dataType;
        }
    }

    /**
     * Returns whether the given type may be used as an OLAP key column.
     */
    public static boolean isEligibleKeyType(DataType type) {
        return !type.isFloatLikeType()
                && !type.isStringType()
                && !type.isArrayType()
                && !type.isBitmapType()
                && !type.isHllType()
                && !type.isQuantileStateType()
                && !type.isJsonType()
                && !type.isVariantType()
                && !type.isMapType()
                && !type.isStructType()
                && !type.isFileType();
    }

    private void checkKeyColumnType(boolean isOlap) {
        if (isOlap && !isEligibleKeyType(type)) {
            if (type.isFloatLikeType()) {
                throw new AnalysisException("Float or double can not used as a key, use decimal instead.");
            } else if (type.isStringType()) {
                throw new AnalysisException("String Type should not be used in key column[" + name + "]");
            } else if (type.isArrayType()) {
                throw new AnalysisException("Array can only be used in the non-key column of"
                        + " the duplicate table at present.");
            } else if (type.isBitmapType() || type.isHllType() || type.isQuantileStateType()) {
                throw new AnalysisException("Key column can not set complex type:" + name);
            } else if (type.isJsonType()) {
                throw new AnalysisException("JsonType type should not be used in key column[" + getName() + "].");
            } else if (type.isVariantType()) {
                throw new AnalysisException("Variant type should not be used in key column[" + getName() + "].");
            } else if (type.isMapType()) {
                throw new AnalysisException("Map can only be used in the non-key column of"
                        + " the duplicate table at present.");
            } else if (type.isStructType()) {
                throw new AnalysisException("Struct can only be used in the non-key column of"
                        + " the duplicate table at present.");
            } else {
                throw new AnalysisException("Type " + type.toSql() + " can not be used in key column["
                        + getName() + "].");
            }
        }
    }

    /**
     * validate column definition and analyze
     */
    public void validate(boolean isOlap, Set<String> keysSet, Set<String> clusterKeySet, boolean isEnableMergeOnWrite,
            KeysType keysType) {
        validate(isOlap, keysSet, clusterKeySet, isEnableMergeOnWrite, keysType, false);
    }

    public void validate(boolean isOlap, Set<String> keysSet, Set<String> clusterKeySet, boolean isEnableMergeOnWrite,
            KeysType keysType, boolean isSystemGeneratedTable) {
        validateInternal(isOlap, keysSet, clusterKeySet, isEnableMergeOnWrite, keysType, false,
                isSystemGeneratedTable);
    }

    /**
     * Validate a nested field whose name is scoped by its parent path rather than the Doris top-level column namespace.
     */
    public void validateNestedColumn(boolean isOlap, Set<String> keysSet, Set<String> clusterKeySet,
            boolean isEnableMergeOnWrite, KeysType keysType) {
        validateInternal(isOlap, keysSet, clusterKeySet, isEnableMergeOnWrite, keysType, true, false);
    }

    private void validateInternal(boolean isOlap, Set<String> keysSet, Set<String> clusterKeySet,
            boolean isEnableMergeOnWrite, KeysType keysType, boolean nestedColumn, boolean isSystemGeneratedTable) {
        try {
            // if enableAddHiddenColumn is true, can add hidden column.
            // So does not check if the column name starts with __DORIS_
            if (nestedColumn) {
                FeNameFormat.checkColumnNameBypassSystemColumnPrefix(name);
            } else if (enableAddHiddenColumn) {
                FeNameFormat.checkColumnNameBypassHiddenColumn(name);
            } else {
                FeNameFormat.checkColumnName(name);
            }

            FeNameFormat.checkColumnCommentLength(comment);
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e);
        }
        if (!nestedColumn && type.isVariantType() && name.indexOf('.') != -1) {
            throw new AnalysisException(
                    "Cannot use `VARIANT` type column named with a `.` character: " + name);
        }
        if (compressionType != null && !isOlap) {
            throw new AnalysisException(
                    "COMPRESSION is only supported for OLAP table columns, column: " + name);
        }
        // The per-column codec only reaches BE for non-cloud tablets: the cloud tablet-schema
        // producer (ColumnToProtobuf.toPb) does not serialize the override, so accepting it in
        // cloud mode would silently drop the requested codec. Reject it until cloud is wired up.
        if (compressionType != null && Config.isCloudMode()) {
            throw new AnalysisException(
                    "COMPRESSION is not supported in cloud mode, column: " + name);
        }
        // A per-column codec only stamps the top-level column meta. For ARRAY/MAP/STRUCT/VARIANT
        // the bulk of the bytes live in child/sub-columns that never receive the override, so the
        // requested codec would be silently dropped for that data. Reject it instead.
        if (compressionType != null
                && (type.isArrayType() || type.isMapType() || type.isStructType()
                        || type.isVariantType())) {
            throw new AnalysisException(
                    "COMPRESSION is not supported for complex type columns (ARRAY/MAP/STRUCT/VARIANT),"
                            + " column: " + name);
        }
        // AGG_STATE serializes to a function-dependent physical layout; some functions (e.g.
        // ARRAY_AGG/MAP_AGG) dispatch to ARRAY/MAP segment writers whose child/auxiliary metas
        // never receive the override codec+level, so the state would be stored with an
        // inconsistent policy. Reject it like the other complex types above.
        if (compressionType != null && type.isAggStateType()) {
            throw new AnalysisException(
                    "COMPRESSION is not supported for AGG_STATE columns, column: " + name);
        }
        type.validateDataType();
        if (type.typeContainsFile()) {
            throw new AnalysisException("Invalid type " + type.toCatalogDataType().toSql() + " for column '" + name
                    + "': FILE and types containing FILE cannot be used as table columns");
        }
        type = updateCharacterTypeLength(type);
        if (!isSystemGeneratedTable && isOlap && keysType != KeysType.AGG_KEYS && isAggregateTableOnlyType()
                && !Config.enable_non_aggregate_table_state_types) {
            throw new AnalysisException(String.format(
                    "%s type is only supported in aggregate key tables, column: %s. "
                            + "Set FE config 'enable_non_aggregate_table_state_types' to true to temporarily allow it",
                    type.toSql(), name));
        }
        if (type.isArrayType()) {
            int depth = 0;
            DataType curType = type;
            while (curType.isArrayType()) {
                curType = ((ArrayType) curType).getItemType();
                depth++;
            }
            if (depth > 9) {
                throw new AnalysisException("Type exceeds the maximum nesting depth of 9");
            }
        }
        if (type.isHllType() || type.isQuantileStateType() || type.isBitmapType()) {
            if (isKey) {
                throw new AnalysisException("Key column can not set complex type:" + name);
            }
            if (keysType.equals(KeysType.AGG_KEYS)) {
                if (aggType == null) {
                    throw new AnalysisException("complex type have to use aggregate function: " + name);
                }
            }
            if (isNullable) {
                throw new AnalysisException("complex type column must be not nullable, column:" + name);
            }
        }

        if (keysSet.contains(name)) {
            isKey = true;
        }

        // check keys type
        if (isKey || clusterKeySet.contains(name)) {
            checkKeyColumnType(isOlap);
        }

        if (aggType != null) {
            if (isKey) {
                throw new AnalysisException(
                        String.format("Key column %s can not set aggregation type", name));
            }
            // check if aggregate type is valid
            if (aggType != AggregateType.GENERIC
                    && !aggType.checkCompatibility(type.toCatalogDataType().getPrimitiveType())) {
                throw new AnalysisException(String.format("Aggregate type %s is not compatible with primitive type %s",
                        aggType, type.toSql()));
            }
            if (aggType == AggregateType.GENERIC) {
                if (!SessionVariable.enableAggState()) {
                    throw new AnalysisException("agg state not enable, need set enable_agg_state=true");
                }
            }
        } else if (aggType == null && isOlap && !isKey) {
            Preconditions.checkState(keysType != null, "keysType is null");
            if (keysType.equals(KeysType.DUP_KEYS)) {
                aggType = AggregateType.NONE;
            } else if (keysType.equals(KeysType.UNIQUE_KEYS) && isEnableMergeOnWrite) {
                aggType = AggregateType.NONE;
            } else if (!keysType.equals(KeysType.AGG_KEYS)) {
                aggType = AggregateType.REPLACE;
            } else {
                throw new AnalysisException("should set aggregation type to non-key column in aggregate key table");
            }
        }

        if (isOlap) {
            if (!isKey) {
                if (keysType.equals(KeysType.UNIQUE_KEYS)) {
                    if (isEnableMergeOnWrite) {
                        aggTypeImplicit = false;
                    } else {
                        aggTypeImplicit = true;
                    }
                } else if (keysType.equals(KeysType.DUP_KEYS)) {
                    aggTypeImplicit = true;
                }
            }

            // If aggregate type is REPLACE_IF_NOT_NULL, we set it nullable.
            // If default value is not set, we set it NULL
            if (aggType == AggregateType.REPLACE_IF_NOT_NULL) {
                if (!isNullable) {
                    throw new AnalysisException(
                            "REPLACE_IF_NOT_NULL column must be nullable, maybe should use REPLACE, column:" + name);
                }
                if (!defaultValue.isPresent()) {
                    defaultValue = Optional.of(DefaultValue.NULL_DEFAULT_VALUE);
                }
            }
        }

        // check default value
        if (type.isHllType()) {
            if (defaultValue.isPresent()) {
                throw new AnalysisException("Hll type column can not set default value");
            }
            defaultValue = Optional.of(DefaultValue.HLL_EMPTY_DEFAULT_VALUE);
        } else if (type.isBitmapType()) {
            if (defaultValue.isPresent() && isOlap && defaultValue.get() != DefaultValue.NULL_DEFAULT_VALUE
                    && !defaultValue.get().getValue().equals(DefaultValue.BITMAP_EMPTY_DEFAULT_VALUE.getValue())) {
                throw new AnalysisException("Bitmap type column default value only support "
                        + DefaultValue.BITMAP_EMPTY_DEFAULT_VALUE);
            }
            defaultValue = Optional.of(DefaultValue.BITMAP_EMPTY_DEFAULT_VALUE);
        } else if (type.isArrayType() && defaultValue.isPresent() && isOlap
                && defaultValue.get() != DefaultValue.NULL_DEFAULT_VALUE && !defaultValue.get()
                .getValue().equals(DefaultValue.ARRAY_EMPTY_DEFAULT_VALUE.getValue())) {
            throw new AnalysisException("Array type column default value only support null or "
                    + DefaultValue.ARRAY_EMPTY_DEFAULT_VALUE);
        } else {
            validateComplexTypeDefaultValue();
        }

        if (!isNullable && defaultValue.isPresent()
                && defaultValue.get() == DefaultValue.NULL_DEFAULT_VALUE) {
            throw new AnalysisException(
                    "Can not set null default value to non nullable column: " + name);
        }

        if (defaultValue.isPresent()
                && defaultValue.get().getValue() != null
                && type.toCatalogDataType().isScalarType()) {
            try {
                ColumnDef.validateDefaultValue(type.toCatalogDataType(),
                        defaultValue.get().getValue(), defaultValue.get().getDefaultValueExprDef());
                if (!isOlap && type.isTimeStampNsType()
                        && defaultValue.get().getDefaultValueExprDef() == null) {
                    // Connectors receive civil SQL defaults, not numeric epoch carriers. Normalize
                    // with the same parser as validation so compact dates cannot become epoch nanos.
                    defaultValue = Optional.of(new DefaultValue(
                            new TimeStampNsLiteral(defaultValue.get().getValue()).getStringValue()));
                }
            } catch (Exception e) {
                throw new AnalysisException(e.getMessage(), e);
            }
        }
        if (onUpdateDefaultValue.isPresent()
                && onUpdateDefaultValue.get().getValue() != null
                && type.toCatalogDataType().isScalarType()) {
            try {
                ColumnDef.validateDefaultValue(type.toCatalogDataType(),
                        onUpdateDefaultValue.get().getValue(), onUpdateDefaultValue.get().getDefaultValueExprDef());
            } catch (Exception e) {
                throw new AnalysisException("meet error when validating the on update value of column["
                        + name + "], reason: " + e.getMessage());
            }
            if (onUpdateDefaultValue.get().isCurrentTimeStamp()) {
                if (!defaultValue.isPresent() || !defaultValue.get().isCurrentTimeStamp()) {
                    throw new AnalysisException("You must set the default value of the column["
                            + name + "] to CURRENT_TIMESTAMP when using 'ON UPDATE CURRENT_TIMESTAMP'.");
                }
            } else if (onUpdateDefaultValue.get().isCurrentTimeStampWithPrecision()) {
                if (!defaultValue.isPresent() || !defaultValue.get().isCurrentTimeStampWithPrecision()) {
                    throw new AnalysisException("You must set the default value of the column["
                            + name + "] to CURRENT_TIMESTAMP when using 'ON UPDATE CURRENT_TIMESTAMP'.");
                }
                long precision1 = onUpdateDefaultValue.get().getCurrentTimeStampPrecision();
                long precision2 = defaultValue.get().getCurrentTimeStampPrecision();
                if (precision1 != precision2) {
                    throw new AnalysisException("The precision of the default value of column["
                            + name + "] should be the same with the precision in 'ON UPDATE CURRENT_TIMESTAMP'.");
                }
            }
        }

        // from old planner CreateTableStmt's analyze method, after call columnDef.analyze(engineName.equals("olap"));
        if (isOlap && type.isComplexType()) {
            if (isKey) {
                throw new AnalysisException(type.toCatalogDataType().getPrimitiveType()
                        + " can only be used in the non-key column at present.");
            }
            if (type.isAggStateType()) {
                if (aggType == null) {
                    throw new AnalysisException(type.toCatalogDataType().getPrimitiveType()
                            + " column must have aggregation type");
                } else {
                    if (aggType != AggregateType.GENERIC
                            && aggType != AggregateType.NONE
                            && aggType != AggregateType.REPLACE
                            && aggType != AggregateType.REPLACE_IF_NOT_NULL) {
                        throw new AnalysisException(type.toCatalogDataType().getPrimitiveType()
                                + " column can't support aggregation " + aggType);
                    }
                }
            } else {
                if (aggType != null && aggType != AggregateType.NONE && aggType != AggregateType.REPLACE
                        && aggType != AggregateType.REPLACE_IF_NOT_NULL) {
                    throw new AnalysisException(type.toCatalogDataType().getPrimitiveType()
                            + " column can't support aggregation " + aggType);
                }
            }
        }

        if (type.isTimeType()) {
            throw new AnalysisException("Time type is not supported for olap table");
        }
        validateGeneratedColumnInfo();
    }

    /**
     * Validate non-null defaults for complex types before connector-specific validation.
     */
    public void validateComplexTypeDefaultValue() throws AnalysisException {
        if (!defaultValue.isPresent() || defaultValue.get() == DefaultValue.NULL_DEFAULT_VALUE) {
            return;
        }
        if (type.isMapType()) {
            throw new AnalysisException("Map type column default value just support null");
        } else if (type.isStructType()) {
            throw new AnalysisException("Struct type column default value just support null");
        } else if (type.isJsonType() || type.isVariantType()) {
            throw new AnalysisException("Json or Variant type column default value just support null");
        }
    }

    /**
     * translate to catalog create table stmt
     */
    public Column translateToCatalogStyle() {
        Column column = new Column(name, type.toCatalogDataType(), isKey, aggType, isNullable,
                autoIncInitValue, defaultValue.map(DefaultValue::getValue).orElse(null), comment, isVisible,
                defaultValue.map(DefaultValue::getDefaultValueExprDef).orElse(null), Column.COLUMN_UNIQUE_ID_INIT_VALUE,
                defaultValue.map(DefaultValue::getValue).orElse(null), onUpdateDefaultValue.isPresent(),
                onUpdateDefaultValue.map(DefaultValue::getDefaultValueExprDef).orElse(null), clusterKeyId,
                generatedColumnDesc.map(GeneratedColumnDesc::translateToInfo).orElse(null),
                generatedColumnsThatReferToThis,
                generatedColumnDesc.map(desc -> desc.getSessionVariables().orElseGet(() ->
                        ConnectContextUtil.getAffectQueryResultInPlanVariables(ConnectContext.get())))
                        .orElse(null)
                );
        column.setAggregationTypeImplicit(aggTypeImplicit);
        if (compressionType != null) {
            column.setCompression(compressionType, compressionLevel);
        }
        return column;
    }

    /**
     * translate to catalog column for schema change
     */
    public Column translateToCatalogStyleForSchemaChange() {
        Column column = new Column(name, type.toCatalogDataType(), isKey, aggType, isNullable,
                autoIncInitValue, defaultValue.map(DefaultValue::getValue).orElse(null), comment, isVisible,
                defaultValue.map(DefaultValue::getDefaultValueExprDef).orElse(null), Column.COLUMN_UNIQUE_ID_INIT_VALUE,
                defaultValue.map(value -> value.getRawValue(type)).orElse(null), onUpdateDefaultValue.isPresent(),
                onUpdateDefaultValue.map(DefaultValue::getDefaultValueExprDef).orElse(null), clusterKeyId,
                generatedColumnDesc.map(GeneratedColumnDesc::translateToInfo).orElse(null),
                generatedColumnsThatReferToThis,
                generatedColumnDesc.map(desc -> desc.getSessionVariables().orElseGet(() ->
                        ConnectContextUtil.getAffectQueryResultInPlanVariables(ConnectContext.get())))
                        .orElse(null));
        column.setNullableSpecified(nullableSpecified);
        column.setCommentSpecified(commentSpecified);
        column.setAggregationTypeImplicit(aggTypeImplicit);
        if (compressionType != null) {
            column.setCompression(compressionType, compressionLevel);
        }
        return column;
    }

    /**
     * add hidden column
     */
    public static ColumnDefinition newDeleteSignColumnDefinition() {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.DELETE_SIGN, TinyIntType.INSTANCE, false, null,
                false, Optional.of(new DefaultValue(DefaultValue.ZERO_NUMBER)),
                "doris delete flag hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * add hidden column
     */
    public static ColumnDefinition newDeleteSignColumnDefinition(AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.DELETE_SIGN, TinyIntType.INSTANCE, false,
                        aggregateType, false, Optional.of(new DefaultValue(DefaultValue.ZERO_NUMBER)),
                "doris delete flag hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * add hidden column
     */
    public static ColumnDefinition newSequenceColumnDefinition(DataType type) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.SEQUENCE_COL, type, false, null,
                true, Optional.empty(),
                "sequence column hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * add hidden column
     */
    public static ColumnDefinition newSequenceColumnDefinition(DataType type, AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.SEQUENCE_COL, type, false, aggregateType,
                true, Optional.empty(),
                "sequence column hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * add hidden column
     */
    public static ColumnDefinition newRowStoreColumnDefinition(AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.ROW_STORE_COL, StringType.INSTANCE, false,
                        aggregateType, false, Optional.of(new DefaultValue("")),
                "doris row store hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * add hidden column
     */
    public static ColumnDefinition newVersionColumnDefinition(AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.VERSION_COL, BigIntType.INSTANCE, false,
                    aggregateType, false, Optional.of(new DefaultValue(DefaultValue.ZERO_NUMBER)),
                "doris version hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * add hidden column __DORIS_COMMIT_TSO_COL__ for time-travel on dup / mow tables.
     */
    public static ColumnDefinition newCommitTsoColumnDefinition(AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.COMMIT_TSO_COL, BigIntType.INSTANCE, false,
                    aggregateType, false, Optional.of(new DefaultValue(DefaultValue.ZERO_NUMBER)),
                "doris commit tso hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /** Add the nullable row TTL hidden column. */
    public static ColumnDefinition newTtlColumnDefinition(DataType dataType, AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.TTL_COL, dataType, false,
                aggregateType, true, Optional.of(DefaultValue.NULL_DEFAULT_VALUE),
                "row ttl hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);
        return columnDefinition;
    }

    /**
     * add hidden column __DORIS_ROW_LSN_COL__ for stable row identity on changelog tables.
     */
    public static ColumnDefinition newRowLsnColumnDefinition(AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.ROW_LSN_COL, BigIntType.INSTANCE, false,
                    aggregateType, false, Optional.of(new DefaultValue(DefaultValue.ZERO_NUMBER)),
                "doris row lsn hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    /**
     * used in CreateTableInfo.validate(), specify the default value as DefaultValue.NULL_DEFAULT_VALUE
     * becasue ColumnDefinition.validate() will check that bitmap type column don't set default value
     * and then set the default value of that column to bitmap_empty()
     */
    public static ColumnDefinition newSkipBitmapColumnDef(AggregateType aggregateType) {
        ColumnDefinition columnDefinition = new ColumnDefinition(Column.SKIP_BITMAP_COL, BitmapType.INSTANCE, false,
                aggregateType, false, Optional.of(DefaultValue.BITMAP_EMPTY_DEFAULT_VALUE),
                "doris skip bitmap hidden column", false);
        columnDefinition.setEnableAddHiddenColumn(true);

        return columnDefinition;
    }

    public Optional<GeneratedColumnDesc> getGeneratedColumnDesc() {
        return generatedColumnDesc;
    }

    public void setGeneratedColumnDesc(GeneratedColumnDesc generatedColumnDesc) {
        this.generatedColumnDesc = Optional.of(generatedColumnDesc);
    }

    public long getAutoIncInitValue() {
        return autoIncInitValue;
    }

    public void addGeneratedColumnsThatReferToThis(List<String> list) {
        generatedColumnsThatReferToThis.addAll(list);
    }

    public void setEnableAddHiddenColumn(boolean enableAddHiddenColumn) {
        this.enableAddHiddenColumn = enableAddHiddenColumn;
    }

    private void validateGeneratedColumnInfo() {
        // for generated column
        if (generatedColumnDesc.isPresent()) {
            if (autoIncInitValue != -1) {
                throw new AnalysisException("Generated columns cannot be auto_increment.");
            }
            if (defaultValue.isPresent() && !defaultValue.get().equals(DefaultValue.NULL_DEFAULT_VALUE)) {
                throw new AnalysisException("Generated columns cannot have default value.");
            }
            if (onUpdateDefaultValue.isPresent()) {
                throw new AnalysisException("Generated columns cannot have on update default value.");
            }
        }
    }

    /**
     * nameEquals
     */
    public boolean nameEquals(String otherColName, boolean ignorePrefix) {
        if (CaseSensibility.COLUMN.getCaseSensibility()) {
            if (!ignorePrefix) {
                return name.equals(otherColName);
            } else {
                return removeNamePrefix(name).equals(removeNamePrefix(otherColName));
            }
        } else {
            if (!ignorePrefix) {
                return name.equalsIgnoreCase(otherColName);
            } else {
                return removeNamePrefix(name).equalsIgnoreCase(removeNamePrefix(otherColName));
            }
        }
    }

    public static String removeNamePrefix(String colName) {
        if (colName.startsWith(Column.SHADOW_NAME_PREFIX)) {
            return colName.substring(Column.SHADOW_NAME_PREFIX.length());
        }
        return colName;
    }
}
