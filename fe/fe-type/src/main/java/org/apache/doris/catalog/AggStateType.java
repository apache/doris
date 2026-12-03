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
import org.apache.doris.thrift.TAggStateSignature;
import org.apache.doris.thrift.TTypeDesc;
import org.apache.doris.thrift.TTypeNode;
import org.apache.doris.thrift.TTypeNodeType;

import com.google.common.base.Strings;
import com.google.gson.annotations.SerializedName;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class AggStateType extends Type {

    @SerializedName(value = "subTypes")
    private List<Type> subTypes;

    @SerializedName(value = "subTypeNullables")
    private List<Boolean> subTypeNullables;

    @SerializedName(value = "resultIsNullable")
    private Boolean resultIsNullable;

    @SerializedName(value = "functionName")
    private String functionName;

    @SerializedName(value = "resultType")
    private Type resultType;

    @SerializedName(value = "beExecVersion")
    private Integer beExecVersion;

    public AggStateType(String functionName, Boolean resultIsNullable, List<Type> subTypes,
            List<Boolean> subTypeNullables) {
        this(functionName, resultIsNullable, subTypes, subTypeNullables, null, Config.be_exec_version);
    }

    public AggStateType(String functionName, Boolean resultIsNullable, List<Type> subTypes,
            List<Boolean> subTypeNullables, Type resultType) {
        this(functionName, resultIsNullable, subTypes, subTypeNullables, resultType, Config.be_exec_version);
    }

    public AggStateType(String functionName, Boolean resultIsNullable, List<Type> subTypes,
            List<Boolean> subTypeNullables, int beExecVersion) {
        this(functionName, resultIsNullable, subTypes, subTypeNullables, null, beExecVersion);
    }

    public AggStateType(String functionName, Boolean resultIsNullable, List<Type> subTypes,
            List<Boolean> subTypeNullables, Type resultType, int beExecVersion) {
        this.resultType = resultType;
        Objects.requireNonNull(subTypes, "subTypes should not be null");
        Objects.requireNonNull(subTypeNullables, "subTypeNullables should not be null");
        if (subTypes.size() != subTypeNullables.size()) {
            throw new IllegalStateException("AggStateType's subTypes.size() [" + subTypes.size()
                    + "] != subTypeNullables.size() [" + subTypeNullables.size() + "]");
        }
        this.functionName = functionName;
        this.subTypes = subTypes;
        this.subTypeNullables = subTypeNullables;
        this.resultIsNullable = resultIsNullable;
        this.beExecVersion = beExecVersion;
    }

    /** Saved result signature, or null for legacy states without result metadata. */
    public Type getResultType() {
        return resultType;
    }

    public List<Type> getSubTypes() {
        return subTypes;
    }

    public List<Boolean> getSubTypeNullables() {
        return subTypeNullables;
    }

    public String getFunctionName() {
        return functionName;
    }

    public boolean getResultIsNullable() {
        return resultIsNullable;
    }

    public int getBeExecVersion() {
        if (beExecVersion == null) {
            // Old catalog JSON has no codec version. Keep its former version selection
            // below 21. For example, query version 16 must still select old function codecs.
            // An upgrade to 21 must not enable new bitmap markers for these old types.
            return Math.min(Config.be_exec_version, Config.UNIFIED_NULLABLE_AGGREGATION_MIN_BE_EXEC_VERSION - 1);
        }
        // New types retain their creation version through replay and query planning.
        // For example, query version 19 must not replace a stored type's version 21.
        return beExecVersion;
    }

    @Override
    public String toSql(int depth) {
        StringBuilder stringBuilder = new StringBuilder();
        stringBuilder.append("agg_state<").append(functionName).append("(");
        for (int i = 0; i < subTypes.size(); i++) {
            if (i > 0) {
                stringBuilder.append(", ");
            }
            stringBuilder.append(subTypes.get(i).toSql());
            if (subTypeNullables.get(i)) {
                stringBuilder.append(" null");
            } else {
                stringBuilder.append(" not null");
            }
        }
        stringBuilder.append(")>");
        return stringBuilder.toString();
    }

    @Override
    public String toString() {
        return toSql();
    }

    @Override
    protected String prettyPrint(int lpad) {
        return Strings.repeat(" ", lpad) + toSql();
    }

    @Override
    public void toThrift(TTypeDesc container) {
        TTypeNode node = new TTypeNode();
        container.types.add(node);
        node.setType(TTypeNodeType.AGG_STATE);
        TAggStateSignature signature = new TAggStateSignature();
        node.setAggState(signature);
        List<TTypeDesc> types = new ArrayList<>();
        for (int i = 0; i < subTypes.size(); i++) {
            TTypeDesc desc = new TTypeDesc();
            desc.setTypes(new ArrayList<>());
            subTypes.get(i).toThrift(desc);
            desc.setIsNullable(subTypeNullables.get(i));
            types.add(desc);
        }
        signature.setSubTypes(types);
        signature.setResultIsNullable(resultIsNullable);
        signature.setFunctionName(functionName);
        signature.setBeExecVersion(getBeExecVersion());
        // Old catalog images omit the signature; retain that marker for the BE legacy reader.
        if (resultType != null) {
            signature.setResultType(resultType.toThrift());
        }
    }

    /** Compare SQL aggregate signatures without selecting a storage codec. */
    public boolean hasSameAggregateSignature(AggStateType other) {
        return Objects.equals(functionName, other.functionName)
                && Objects.equals(resultIsNullable, other.resultIsNullable)
                && Objects.equals(resultType, other.resultType)
                && subTypes.equals(other.subTypes)
                && subTypeNullables.equals(other.subTypeNullables);
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof AggStateType)) {
            return false;
        }
        AggStateType other = (AggStateType) o;
        // Keep both the result signature and the codec in type identity. A cast
        // must retain either difference when the planner converts to catalog types.
        return getBeExecVersion() == other.getBeExecVersion()
                && Objects.equals(functionName, other.functionName)
                && Objects.equals(resultIsNullable, other.resultIsNullable)
                && Objects.equals(resultType, other.resultType)
                && subTypes.equals(other.subTypes)
                && subTypeNullables.equals(other.subTypeNullables);
    }

    @Override
    public int hashCode() {
        // Some nested catalog types have structural equality without structural hashes.
        // A legacy codec can also depend on Config. Omit both from the hash; equal
        // types still have equal hashes, and different types may share a hash.
        return Objects.hash(functionName, resultIsNullable, subTypeNullables);
    }

    public PrimitiveType getPrimitiveType() {
        return PrimitiveType.AGG_STATE;
    }

    @Override
    public int getSlotSize() {
        return PrimitiveType.AGG_STATE.getSlotSize();
    }

    @Override
    public boolean matchesType(Type t) {
        return t.isAggStateType() || t.isStringType();
    }
}
