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

import org.apache.doris.common.Config;
import org.apache.doris.thrift.TScalarType;
import org.apache.doris.thrift.TTypeDesc;
import org.apache.doris.thrift.TVariantSerializeType;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.gson.annotations.SerializedName;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

public class VariantType extends ScalarType {
    private static final Logger LOG = LogManager.getLogger(VariantType.class);
    public static final VariantType COMPUTE_V2_INSTANCE = new VariantType(true);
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

    // Execution-only physical representation for external Parquet Variant. It must never be
    // persisted in Doris table metadata.
    private transient boolean computeV2;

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
        this.computeV2 = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    private VariantType(boolean computeV2) {
        this();
        this.computeV2 = computeV2;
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
        this.computeV2 = false;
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
        this.computeV2 = false;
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
        this.computeV2 = false;
        this.variantSerializeType = TVariantSerializeType.V1;
    }

    public VariantType(ArrayList<VariantField> fields, int variantMaxSubcolumnsCount,
                                                        boolean enableTypedPathsToSparse,
                                                        int variantMaxSparseColumnStatisticsSize,
                                                        int variantSparseHashShardCount,
                                                        boolean enableVariantDocMode,
                                                        long variantDocMaterializationMinRows,
                                                        int variantDocShardCount,
                                                        boolean enableNestedGroup) {
        this(fields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                enableVariantDocMode, variantDocMaterializationMinRows, variantDocShardCount,
                enableNestedGroup, false, TVariantSerializeType.V1);
    }

    public VariantType(ArrayList<VariantField> fields, int variantMaxSubcolumnsCount,
                                                        boolean enableTypedPathsToSparse,
                                                        int variantMaxSparseColumnStatisticsSize,
                                                        int variantSparseHashShardCount,
                                                        boolean enableVariantDocMode,
                                                        long variantDocMaterializationMinRows,
                                                        int variantDocShardCount,
                                                        boolean enableNestedGroup,
                                                        boolean computeV2) {
        this(fields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                enableVariantDocMode, variantDocMaterializationMinRows, variantDocShardCount,
                enableNestedGroup, computeV2, TVariantSerializeType.V1);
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
        this(fields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount,
                enableVariantDocMode, variantDocMaterializationMinRows, variantDocShardCount,
                enableNestedGroup, false, variantSerializeType);
    }

    public VariantType(ArrayList<VariantField> fields, int variantMaxSubcolumnsCount,
                                                        boolean enableTypedPathsToSparse,
                                                        int variantMaxSparseColumnStatisticsSize,
                                                        int variantSparseHashShardCount,
                                                        boolean enableVariantDocMode,
                                                        long variantDocMaterializationMinRows,
                                                        int variantDocShardCount,
                                                        boolean enableNestedGroup,
                                                        boolean computeV2,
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
        this.computeV2 = computeV2;
        this.variantSerializeType = variantSerializeType;
    }

    /** This type with the given serialize type, as a new instance. */
    public VariantType withSerializeType(TVariantSerializeType serializeType) {
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, computeV2, serializeType);
    }

    /** This type with the given variant_enable_typed_paths_to_sparse, as a new instance. */
    public VariantType withEnableTypedPathsToSparse(boolean typedPathsToSparse) {
        return new VariantType(predefinedFields, variantMaxSubcolumnsCount, typedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, computeV2,
                variantSerializeType);
    }

    /** This type with the given max subcolumns count, as a new instance. */
    public VariantType withMaxSubcolumnsCount(int maxSubcolumnsCount) {
        return new VariantType(predefinedFields, maxSubcolumnsCount, enableTypedPathsToSparse,
                variantMaxSparseColumnStatisticsSize, variantSparseHashShardCount, enableVariantDocMode,
                variantDocMaterializationMinRows, variantDocShardCount, enableNestedGroup, computeV2,
                variantSerializeType);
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
        } else if (variantSerializeType != TVariantSerializeType.V2) {
            // A V1 column prints the properties of its mode only, as the versions before the serialize type did;
            // a V1 column refuses the properties of the other mode.
            appendV1Properties(sb);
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
        if (!enableNestedGroup && variantSerializeType == TVariantSerializeType.V2) {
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

    private void appendV1Properties(StringBuilder sb) {
        if (enableVariantDocMode) {
            sb.append("\"variant_enable_doc_mode\" = \"true\"");
            sb.append(",");
            sb.append("\"variant_doc_materialization_min_rows\" = \"")
                    .append(String.valueOf(variantDocMaterializationMinRows)).append("\"");
            sb.append(",");
            sb.append("\"variant_doc_hash_shard_count\" = \"")
                    .append(String.valueOf(variantDocShardCount)).append("\"");
        } else {
            sb.append("\"variant_max_subcolumns_count\" = \"")
                    .append(String.valueOf(variantMaxSubcolumnsCount)).append("\"");
            sb.append(",");
            sb.append("\"variant_enable_typed_paths_to_sparse\" = \"")
                    .append(String.valueOf(enableTypedPathsToSparse)).append("\"");
            sb.append(",");
            sb.append("\"variant_max_sparse_column_statistics_size\" = \"")
                    .append(String.valueOf(variantMaxSparseColumnStatisticsSize)).append("\"");
            sb.append(",");
            // Output at least 1 for backward compatibility: old data without this parameter defaults to 0
            sb.append("\"variant_sparse_hash_shard_count\" = \"")
                    .append(String.valueOf(Math.max(1, variantSparseHashShardCount))).append("\"");
        }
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
        scalarType.setVariantIsV2(Config.enable_variant_v2 || computeV2);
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
                && computeV2 == otherVariantType.computeV2
                && effectiveSerializeType() == otherVariantType.effectiveSerializeType();
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), predefinedFields, variantMaxSubcolumnsCount,
                enableTypedPathsToSparse, effectiveMaxSparseColumnStatisticsSize(),
                effectiveShardCount(), enableVariantDocMode, variantDocMaterializationMinRows,
                enableNestedGroup, computeV2, effectiveSerializeType());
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

    public boolean isComputeV2() {
        return computeV2;
    }

    public TVariantSerializeType getVariantSerializeType() {
        return variantSerializeType;
    }

}
