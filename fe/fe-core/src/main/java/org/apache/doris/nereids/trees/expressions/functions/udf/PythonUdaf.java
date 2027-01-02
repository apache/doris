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

package org.apache.doris.nereids.trees.expressions.functions.udf;

import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Function;
import org.apache.doris.catalog.Function.NullableMode;
import org.apache.doris.catalog.FunctionName;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.FunctionVolatility;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.util.URI;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.VolatileIdentity;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.Udf;
import org.apache.doris.nereids.trees.expressions.functions.agg.AggregateFunction;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;

/**
 * Python UDAF for Nereids
 */
public class PythonUdaf extends AggregateFunction implements ExplicitlyCastableSignature, Udf {
    private final String dbName;
    private final long functionId;
    private final Function.BinaryType binaryType;
    private final FunctionSignature signature;
    private final DataType intermediateType;
    private final NullableMode nullableMode;
    private final FunctionVolatility volatility;
    private final VolatileIdentity volatileIdentity;
    private final String objectFile;
    private final String symbol;
    private final String initFn;
    private final String updateFn;
    private final String mergeFn;
    private final String serializeFn;
    private final String finalizeFn;
    private final String getValueFn;
    private final String removeFn;
    private final String checkSum;
    private final boolean isStaticLoad;
    private final long expirationTime;
    private final int poolSize;
    private final long autoSuspend;
    private final List<String> resolvedPythonPackages;
    private final String runtimeVersion;
    private final String functionCode;

    /**
     * Constructor of UDAF
     */
    public PythonUdaf(String name, long functionId, String dbName, Function.BinaryType binaryType,
                      FunctionSignature signature,
                      DataType intermediateType, NullableMode nullableMode,
                      FunctionVolatility volatility, VolatileIdentity volatileIdentity,
                      String objectFile, String symbol,
                      String initFn, String updateFn, String mergeFn,
                      String serializeFn, String finalizeFn, String getValueFn, String removeFn,
                      boolean isDistinct, String checkSum, boolean isStaticLoad, long expirationTime,
                      String runtimeVersion, String functionCode, int poolSize, long autoSuspend,
                      List<String> resolvedPythonPackages, Expression... args) {
        super(name, isDistinct, args);
        this.dbName = dbName;
        this.functionId = functionId;
        this.binaryType = binaryType;
        this.signature = signature;
        this.intermediateType = intermediateType == null ? signature.returnType : intermediateType;
        this.nullableMode = nullableMode;
        this.volatility = volatility;
        this.volatileIdentity = volatileIdentity;
        this.objectFile = objectFile;
        this.symbol = symbol;
        this.initFn = initFn;
        this.updateFn = updateFn;
        this.mergeFn = mergeFn;
        this.serializeFn = serializeFn;
        this.finalizeFn = finalizeFn;
        this.getValueFn = getValueFn;
        this.removeFn = removeFn;
        this.checkSum = checkSum;
        this.isStaticLoad = isStaticLoad;
        this.expirationTime = expirationTime;
        this.poolSize = poolSize;
        this.autoSuspend = autoSuspend;
        this.resolvedPythonPackages = ImmutableList.copyOf(resolvedPythonPackages);
        this.runtimeVersion = runtimeVersion;
        this.functionCode = functionCode;
    }

    @Override
    public List<FunctionSignature> getSignatures() {
        return ImmutableList.of(signature);
    }

    @Override
    public String getDbName() {
        return dbName;
    }

    @Override
    public long getFunctionId() {
        return functionId;
    }

    @Override
    public boolean hasVarArguments() {
        return signature.hasVarArgs;
    }

    @Override
    public int arity() {
        return signature.argumentsTypes.size();
    }

    @Override
    public NullableMode getNullableMode() {
        return nullableMode;
    }

    /**
     * withChildren.
     */
    @Override
    public PythonUdaf withDistinctAndChildren(boolean isDistinct, List<Expression> children) {
        Preconditions.checkArgument(children.size() == this.children.size());
        return new PythonUdaf(getName(), functionId, dbName, binaryType, signature, intermediateType, nullableMode,
                volatility, volatileIdentity, objectFile, symbol, initFn, updateFn, mergeFn, serializeFn, finalizeFn,
                getValueFn, removeFn,
                isDistinct, checkSum, isStaticLoad, expirationTime, runtimeVersion, functionCode, poolSize, autoSuspend,
                resolvedPythonPackages, children.toArray(new Expression[0]));
    }

    @Override
    public VolatileIdentity getVolatileIdentity() {
        return volatileIdentity;
    }

    @Override
    public PythonUdaf withIgnoreUniqueId(boolean ignoreUniqueId) {
        Preconditions.checkState(isVolatile(), "Only volatile Python UDAF can ignore unique id");
        return new PythonUdaf(getName(), functionId, dbName, binaryType, signature, intermediateType, nullableMode,
                volatility, volatileIdentity.withIgnoreUniqueId(ignoreUniqueId),
                objectFile, symbol, initFn, updateFn, mergeFn, serializeFn, finalizeFn, getValueFn, removeFn,
                distinct, checkSum, isStaticLoad, expirationTime, runtimeVersion, functionCode, poolSize, autoSuspend,
                resolvedPythonPackages, children.toArray(new Expression[0]));
    }

    @Override
    public PythonUdaf withFreshVolatileIdentity() {
        if (volatility != FunctionVolatility.VOLATILE) {
            return this;
        }
        return new PythonUdaf(getName(), functionId, dbName, binaryType, signature, intermediateType, nullableMode,
                volatility, VolatileIdentity.newVolatileIdentity(),
                objectFile, symbol, initFn, updateFn, mergeFn, serializeFn, finalizeFn, getValueFn, removeFn,
                distinct, checkSum, isStaticLoad, expirationTime, runtimeVersion, functionCode, poolSize, autoSuspend,
                resolvedPythonPackages, children.toArray(new Expression[0]));
    }

    @Override
    public boolean equals(Object o) {
        if (!(o instanceof PythonUdaf)) {
            return false;
        }
        PythonUdaf other = (PythonUdaf) o;
        return volatileIdentity.equalsByIdentity(other.volatileIdentity, super.equals(o));
    }

    @Override
    public int computeHashCode() {
        return volatileIdentity.hashCodeByIdentity(super.computeHashCode());
    }

    /**
     * translate catalog python udaf to nereids python udaf
     */
    public static void translateToNereidsFunction(String dbName, org.apache.doris.catalog.AggregateFunction aggregate) {
        String fnName = aggregate.functionName();
        DataType retType = DataType.fromCatalogType(aggregate.getReturnType());
        List<DataType> argTypes = Arrays.stream(aggregate.getArgs())
                .map(DataType::fromCatalogType)
                .collect(Collectors.toList());

        FunctionSignature.FuncSigBuilder sigBuilder = FunctionSignature.ret(retType);
        FunctionSignature sig = aggregate.hasVarArgs()
                ? sigBuilder.varArgs(argTypes.toArray(new DataType[0]))
                : sigBuilder.args(argTypes.toArray(new DataType[0]));

        SlotReference[] arguments = argTypes.stream()
                .map(type -> new SlotReference(type.toString(), type))
                .toArray(SlotReference[]::new);

        DataType intermediateType = null;
        if (aggregate.getIntermediateType() != null) {
            intermediateType = DataType.fromCatalogType(aggregate.getIntermediateType());
        }

        PythonUdaf udaf = new PythonUdaf(fnName, aggregate.getId(), dbName, aggregate.getBinaryType(), sig,
                intermediateType,
                aggregate.getNullableMode(),
                aggregate.getVolatility(),
                Udf.createVolatileIdentity(aggregate.getVolatility()),
                aggregate.getLocation() == null ? null : aggregate.getLocation().getLocation(),
                aggregate.getSymbolName(),
                aggregate.getInitFnSymbol(),
                aggregate.getUpdateFnSymbol(),
                aggregate.getMergeFnSymbol(),
                aggregate.getSerializeFnSymbol(),
                aggregate.getFinalizeFnSymbol(),
                aggregate.getGetValueFnSymbol(),
                aggregate.getRemoveFnSymbol(),
                false,
                aggregate.getChecksum(),
                aggregate.isStaticLoad(),
                aggregate.getExpirationTime(),
                aggregate.getRuntimeVersion(),
                aggregate.getFunctionCode(), aggregate.getPoolSize(), aggregate.getAutoSuspend(),
                aggregate.getResolvedPythonPackages(), arguments);

        PythonUdafBuilder builder = new PythonUdafBuilder(udaf);
        Env.getCurrentEnv().getFunctionRegistry().addUdf(dbName, fnName, builder);
    }

    @Override
    public <R, C> R accept(ExpressionVisitor<R, C> visitor, C context) {
        return visitor.visitPythonUdaf(this, context);
    }

    @Override
    public Function getCatalogFunction() {
        try {
            org.apache.doris.catalog.AggregateFunction expr = new org.apache.doris.catalog.AggregateFunction(
                    new FunctionName(dbName, getName()),
                    signature.argumentsTypes.stream().map(DataType::toCatalogDataType).toArray(Type[]::new),
                    signature.returnType.toCatalogDataType(),
                    signature.hasVarArgs,
                    intermediateType.toCatalogDataType(),
                    objectFile == null ? null : URI.create(objectFile),
                    initFn,
                    updateFn,
                    mergeFn,
                    serializeFn,
                    finalizeFn,
                    getValueFn,
                    removeFn
            );
            expr.setSymbolName(symbol);
            expr.setBinaryType(binaryType);
            expr.setNullableMode(nullableMode);
            expr.setChecksum(checkSum);
            expr.setId(functionId);
            expr.setStaticLoad(isStaticLoad);
            expr.setExpirationTime(expirationTime);
            expr.setRuntimeVersion(runtimeVersion);
            expr.setPoolSize(poolSize);
            expr.setAutoSuspend(autoSuspend);
            expr.setResolvedPythonPackages(resolvedPythonPackages);
            expr.setFunctionCode(functionCode);
            expr.setVolatility(volatility);
            return expr;
        } catch (Exception e) {
            throw new AnalysisException(e.getMessage(), e.getCause());
        }
    }

    @Override
    public FunctionVolatility getVolatility() {
        return volatility;
    }
}
