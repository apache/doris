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

import org.apache.doris.thrift.TPrimitiveType;
import org.apache.doris.thrift.TScalarType;
import org.apache.doris.thrift.TTypeDesc;
import org.apache.doris.thrift.TVariantSerializeType;
import org.apache.doris.thrift.TVariantTemplatePath;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class VariantType extends ScalarType {
    private static final Logger LOG = LogManager.getLogger(VariantType.class);
    @SerializedName(value = "fieldMap")
    private final HashMap<String, VariantField> fieldMap = Maps.newHashMap();

    @SerializedName(value = "fields")
    private final ArrayList<VariantField> predefinedFields;

    @SerializedName(value = "variantMaxSubcolumnsCount")
    private final int variantMaxSubcolumnsCount;

    @SerializedName(value = "enableTypedPathsToSparse")
    private final boolean enableTypedPathsToSparse;

    @SerializedName(value = "variantMaxSparseColumnStatisticsSize")
    private final int variantMaxSparseColumnStatisticsSize;

    @SerializedName(value = "variantSparseHashShardCount")
    private final int variantSparseHashShardCount;

    @SerializedName(value = "enableVariantDocMode")
    private final boolean enableVariantDocMode;

    @SerializedName(value = "variantDocMaterializationMinRows")
    private final long variantDocMaterializationMinRows;

    @SerializedName(value = "variantDocShardCount")
    private final int variantDocShardCount;

    @SerializedName(value = "enableNestedGroup")
    private final boolean enableNestedGroup;

    // Absent from images written before the field existed; Gson reads them through the no-arg constructor,
    // whose V1 default therefore keeps every existing column on its old layout.
    @SerializedName(value = "variantSerializeType")
    private final TVariantSerializeType variantSerializeType;

    private Map<String, String> properties = Maps.newHashMap();

    public VariantType() {
        super(PrimitiveType.VARIANT);
        this.predefinedFields = Lists.newArrayList();
        this.variantMaxSubcolumnsCount = 0;
        this.enableTypedPathsToSparse = false;
        this.variantMaxSparseColumnStatisticsSize = 10000;
        this.variantSparseHashShardCount = 0;
        this.enableVariantDocMode = false;
        this.variantDocMaterializationMinRows = 0L;
        this.variantDocShardCount = 0;
        this.enableNestedGroup = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    public VariantType(ArrayList<VariantField> fields) {
        super(PrimitiveType.VARIANT);
        Preconditions.checkNotNull(fields);
        this.predefinedFields = fields;
        for (VariantField predefinedField : this.predefinedFields) {
            fieldMap.put(predefinedField.getPattern(), predefinedField);
        }
        this.variantMaxSubcolumnsCount = 0;
        this.enableTypedPathsToSparse = false;
        this.variantMaxSparseColumnStatisticsSize = 10000;
        this.variantSparseHashShardCount = 0;
        this.enableVariantDocMode = false;
        this.variantDocMaterializationMinRows = 0L;
        this.variantDocShardCount = 0;
        this.enableNestedGroup = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    public VariantType(Map<String, String> properties) {
        super(PrimitiveType.VARIANT);
        this.predefinedFields = Lists.newArrayList();
        this.properties = properties;
        this.variantMaxSubcolumnsCount = 0;
        this.enableTypedPathsToSparse = false;
        this.variantMaxSparseColumnStatisticsSize = 10000;
        this.variantSparseHashShardCount = 0;
        this.enableVariantDocMode = false;
        this.variantDocMaterializationMinRows = 0L;
        this.variantDocShardCount = 0;
        this.enableNestedGroup = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    public VariantType(ArrayList<VariantField> fields, Map<String, String> properties) {
        super(PrimitiveType.VARIANT);
        Preconditions.checkNotNull(fields);
        this.predefinedFields = fields;
        for (VariantField predefinedField : this.predefinedFields) {
            fieldMap.put(predefinedField.getPattern(), predefinedField);
        }
        this.properties = properties;
        this.variantMaxSubcolumnsCount = 0;
        this.enableTypedPathsToSparse = false;
        this.variantMaxSparseColumnStatisticsSize = 10000;
        this.variantSparseHashShardCount = 0;
        this.enableVariantDocMode = false;
        this.variantDocMaterializationMinRows = 0L;
        this.variantDocShardCount = 0;
        this.enableNestedGroup = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    public VariantType(ArrayList<VariantField> fields, int variantMaxSubcolumnsCount,
                                                        boolean enableTypedPathsToSparse,
                                                        int variantMaxSparseColumnStatisticsSize,
                                                        int variantSparseHashShardCount,
                                                        boolean enableVariantDocMode,
                                                        long variantDocMaterializationMinRows,
                                                        int variantDocShardCount,
                                                        boolean enableNestedGroup,
                                                        TVariantSerializeType variantSerializeType) {
        super(PrimitiveType.VARIANT);
        Preconditions.checkNotNull(fields);
        this.predefinedFields = fields;
        for (VariantField predefinedField : this.predefinedFields) {
            fieldMap.put(predefinedField.getPattern(), predefinedField);
        }
        this.variantMaxSubcolumnsCount = variantMaxSubcolumnsCount;
        this.enableTypedPathsToSparse = enableTypedPathsToSparse;
        this.variantMaxSparseColumnStatisticsSize = variantMaxSparseColumnStatisticsSize;
        this.variantSparseHashShardCount = variantSparseHashShardCount;
        this.enableVariantDocMode = enableVariantDocMode;
        this.variantDocMaterializationMinRows = variantDocMaterializationMinRows;
        this.variantDocShardCount = variantDocShardCount;
        this.enableNestedGroup = enableNestedGroup;
        this.variantSerializeType = variantSerializeType;
    }

    /** This type with the given serialize type, as a new instance. */
    public VariantType withSerializeType(TVariantSerializeType serializeType) {
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, serializeType);
    }

    /** This type with the given variant_enable_typed_paths_to_sparse, as a new instance. */
    public VariantType withEnableTypedPathsToSparse(boolean typedPathsToSparse) {
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, typedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, variantSerializeType);
    }

    /** This type with the given max subcolumns count, as a new instance. */
    public VariantType withMaxSubcolumnsCount(int maxSubcolumnsCount) {
        return new VariantType(predefinedFields, maxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, variantSerializeType);
    }

    /**
     * The layout a changelog stores this column with, as a new instance; this one is untouched. Both images of a
     * changelog row are only read whole, so every path goes to the sparse column (V2 with no dynamic subcolumn and
     * typed paths sent to the sparse column) whatever this column's layout is. The predefined fields stay, so typed
     * paths keep their types.
     */
    public VariantType forChangelog() {
        Preconditions.checkState(getClass() == VariantType.class,
                "forChangelog copies a plain VariantType, not %s", getClass().getName());
        // the sparse column needs a statistics size, which a column can state as 0
        int sparseColumnStatisticsSize = variantMaxSparseColumnStatisticsSize > 0
                ? variantMaxSparseColumnStatisticsSize : 10000;
        return new VariantType(predefinedFields,
                /*variantMaxSubcolumnsCount*/ 0,
                /*enableTypedPathsToSparse*/ true,
                /*variantMaxSparseColumnStatisticsSize*/ sparseColumnStatisticsSize,
                /*variantSparseHashShardCount*/ variantSparseHashShardCount,
                /*variantEnableDocMode*/ false,
                /*variantDocMaterializationMinRows*/ 0L,
                /*variantDocShardCount*/ 0,
                /*enableNestedGroup*/ false,
                /*variantSerializeType*/ TVariantSerializeType.V2);
    }

    @Override
    public String toSql(int depth) {
        StringBuilder sb = new StringBuilder();
        sb.append("variant");
        sb.append("<");
        if (!predefinedFields.isEmpty()) {
            sb.append(predefinedFields.stream()
                                .map(variantField -> variantField.toSql(depth)).collect(Collectors.joining(",")));
            sb.append(",");
        }

        sb.append("PROPERTIES (");
        if (enableNestedGroup) {
            // A nested group column has no subcolumn or doc mode settings, the parser clears them.
            sb.append("\"variant_enable_nested_group\" = \"true\"");
        } else if (enableVariantDocMode) {
            sb.append("\"variant_enable_doc_mode\" = \"")
                                    .append(String.valueOf(enableVariantDocMode)).append("\"");
            sb.append(",");
            sb.append("\"variant_max_subcolumns_count\" = \"")
                                    .append(String.valueOf(variantMaxSubcolumnsCount)).append("\"");
        } else {
            sb.append("\"variant_max_subcolumns_count\" = \"")
                                    .append(String.valueOf(variantMaxSubcolumnsCount)).append("\"");
            sb.append(",");
            sb.append("\"variant_max_sparse_column_statistics_size\" = \"")
                                        .append(String.valueOf(variantMaxSparseColumnStatisticsSize)).append("\"");
        }
        if (!enableNestedGroup) {
            sb.append(",");
            sb.append("\"variant_doc_materialization_min_rows\" = \"")
                                        .append(String.valueOf(variantDocMaterializationMinRows)).append("\"");
            sb.append(",");
            // The field of the column's mode holds the shard count. Output at least 1 for backward compatibility:
            // old data without the parameter defaults to 0.
            sb.append("\"variant_doc_hash_shard_count\" = \"")
                    .append(String.valueOf(effectiveShardCount())).append("\"");
        }
        sb.append(")>");
        return sb.toString();
    }

    public ArrayList<VariantField> getPredefinedFields() {
        return predefinedFields;
    }

    @Override
    public void toThrift(TTypeDesc container) {
        super.toThrift(container);
        TScalarType scalarType = container.getTypes().get(container.getTypes().size() - 1).scalar_type;
        // set the count
        scalarType.setVariantMaxSubcolumnsCount(variantMaxSubcolumnsCount);
        scalarType.setVariantEnableDocMode(enableVariantDocMode);
        scalarType.setVariantIsV2(true);
        List<TVariantTemplatePath> templatePaths = collectTemplatePaths();
        if (!templatePaths.isEmpty()) {
            scalarType.setVariantTemplatePaths(templatePaths);
        }
    }

    /**
     * The predefined fields in declaration order, each with its type (an ARRAY field with its item type), for
     * the BE's parser; an empty list when no field is DECIMAL or LARGEINT (or ARRAY of one), the two types that
     * change how a JSON number is read. On a path whose first matching field is DECIMAL a number is parsed from
     * its text instead of through a binary64; on one whose first matching field is LARGEINT an integer beyond
     * 64 bits is read exactly from its text, where the parser otherwise rejects the whole document. The whole
     * template rides so the BE matches a path the way the shredder does, first field wins: with
     * 'amount*':string before 'amount':decimal(10,2) the number under "amount" stays off the text path on both
     * sides. Precision and scale stay behind: the BE reads the number exactly and the template's own cast
     * applies them. A template cannot hold a DECIMALV2 field.
     *
     * <p>Every TTypeDesc of the type asks, a read query's included, so a template that sends nothing is decided
     * before any field is mapped: it builds nothing and refuses nothing.
     */
    public List<TVariantTemplatePath> collectTemplatePaths() {
        if (!readsNumbersFromText()) {
            return Collections.emptyList();
        }
        List<TVariantTemplatePath> paths = Lists.newArrayListWithCapacity(predefinedFields.size());
        for (VariantField field : predefinedFields) {
            TVariantTemplatePath path = new TVariantTemplatePath();
            path.setPattern(field.getPattern());
            path.setIsGlob(field.getPatternType() != PatternType.MATCH_NAME);
            path.setType(templateFieldType(leafTypeOf(field).getPrimitiveType()));
            paths.add(path);
        }
        return paths;
    }

    /**
     * Whether the template declares a DECIMAL or LARGEINT field, an ARRAY of one included: the two types that
     * change how a JSON number is read, and the only reason a template rides to the BE.
     */
    public boolean readsNumbersFromText() {
        for (VariantField field : predefinedFields) {
            Type leafType = leafTypeOf(field);
            if (leafType.isDecimalV3() || leafType.isLargeIntType()) {
                return true;
            }
        }
        return false;
    }

    private static Type leafTypeOf(VariantField field) {
        Type type = field.getType();
        return type instanceof ArrayType ? ((ArrayType) type).getItemType() : type;
    }

    /**
     * {@link PrimitiveType#toThrift} refuses TIMESTAMP_NS while be_exec_version admits a BE that does not know
     * the type, because a value of it could reach that BE. No value travels here: the type only names a field
     * of the template, and only a BE that reads this list sees it, which is a BE that knows the type. Refusing
     * would fail a query for a field it does not even read.
     */
    private static TPrimitiveType templateFieldType(PrimitiveType type) {
        return type == PrimitiveType.TIMESTAMP_NS ? TPrimitiveType.TIMESTAMP_NS : type.toThrift();
    }

    @Override
    public boolean supportSubType(Type subType) {
        for (Type supportedType : Type.getVariantSubTypes()) {
            // Only one level of array is supported
            if (subType.getPrimitiveType() == PrimitiveType.ARRAY
                    && ((ArrayType) subType).getItemType().getPrimitiveType() != PrimitiveType.ARRAY) {
                return supportSubType(((ArrayType) subType).getItemType());
            }
            if (subType.getPrimitiveType() == supportedType.getPrimitiveType()) {
                return true;
            }
        }
        return false;
    }

    private int effectiveShardCount() {
        if (enableNestedGroup) {
            return 0;
        }
        return Math.max(1, enableVariantDocMode ? variantDocShardCount : variantSparseHashShardCount);
    }

    private int effectiveMaxSparseColumnStatisticsSize() {
        if (enableNestedGroup || enableVariantDocMode) {
            return 0;
        }
        return variantMaxSparseColumnStatisticsSize;
    }

    private TVariantSerializeType effectiveSerializeType() {
        // the serialize type only changes what a max subcolumns count of 0 means
        return (variantMaxSubcolumnsCount != 0 || enableNestedGroup) ? null : variantSerializeType;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof VariantType)) {
            return false;
        }
        VariantType otherVariantType = (VariantType) other;
        return Objects.equals(otherVariantType.getPredefinedFields(), predefinedFields)
                && variantMaxSubcolumnsCount == otherVariantType.variantMaxSubcolumnsCount
                && enableTypedPathsToSparse == otherVariantType.enableTypedPathsToSparse
                && effectiveMaxSparseColumnStatisticsSize()
                        == otherVariantType.effectiveMaxSparseColumnStatisticsSize()
                && effectiveShardCount() == otherVariantType.effectiveShardCount()
                && enableVariantDocMode == otherVariantType.enableVariantDocMode
                && variantDocMaterializationMinRows == otherVariantType.variantDocMaterializationMinRows
                && enableNestedGroup == otherVariantType.enableNestedGroup
                && effectiveSerializeType() == otherVariantType.effectiveSerializeType();
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), predefinedFields, variantMaxSubcolumnsCount,
                enableTypedPathsToSparse, effectiveMaxSparseColumnStatisticsSize(),
                effectiveShardCount(), enableVariantDocMode, variantDocMaterializationMinRows,
                enableNestedGroup, effectiveSerializeType());
    }

    @Override
    public boolean matchesType(Type type) {
        return type.isVariantType();
    }

    public int getVariantMaxSubcolumnsCount() {
        return variantMaxSubcolumnsCount;
    }

    public boolean getEnableTypedPathsToSparse() {
        return enableTypedPathsToSparse;
    }

    public Map<String, String> getProperties() {
        return properties;
    }

    public int getVariantMaxSparseColumnStatisticsSize() {
        return variantMaxSparseColumnStatisticsSize;
    }

    public int getVariantSparseHashShardCount() {
        return variantSparseHashShardCount;
    }

    public boolean getEnableVariantDocMode() {
        return enableVariantDocMode;
    }

    public long getvariantDocMaterializationMinRows() {
        return variantDocMaterializationMinRows;
    }

    public int getVariantDocShardCount() {
        return variantDocShardCount;
    }

    public boolean getEnableNestedGroup() {
        return enableNestedGroup;
    }

    public TVariantSerializeType getVariantSerializeType() {
        return variantSerializeType;
    }

}
