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

package org.apache.doris.nereids.trees.expressions.functions;

import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.FunctionSignature.TripleFunction;
import org.apache.doris.common.Pair;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DateTimeV2Type;
import org.apache.doris.nereids.types.DateV2Type;
import org.apache.doris.nereids.types.DecimalV2Type;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.NullType;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.coercion.AdjustableScaleTimeType;
import org.apache.doris.nereids.types.coercion.AnyDataType;
import org.apache.doris.nereids.types.coercion.ComplexDataType;
import org.apache.doris.nereids.types.coercion.FollowToAnyDataType;
import org.apache.doris.nereids.types.coercion.FollowToArgumentType;
import org.apache.doris.nereids.util.ResponsibilityChain;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

/** ComputeSignatureHelper */
public class ComputeSignatureHelper {

    /** implementAbstractReturnType */
    public static FunctionSignature implementFollowToArgumentReturnType(
            FunctionSignature signature, List<Expression> arguments) {
        return signature.withReturnType(replaceFollowToArgumentReturnType(
                signature.returnType, signature.argumentsTypes));
    }

    private static DataType replaceFollowToArgumentReturnType(DataType returnType, List<DataType> argumentTypes) {
        if (returnType instanceof ArrayType) {
            return ArrayType.of(replaceFollowToArgumentReturnType(
                    ((ArrayType) returnType).getItemType(), argumentTypes));
        } else if (returnType instanceof MapType) {
            return MapType.of(replaceFollowToArgumentReturnType(((MapType) returnType).getKeyType(), argumentTypes),
                    replaceFollowToArgumentReturnType(((MapType) returnType).getValueType(), argumentTypes));
        } else if (returnType instanceof StructType) {
            // TODO: do not support struct type now
            // throw new AnalysisException("do not support struct type now");
            return returnType;
        } else if (returnType instanceof FollowToArgumentType) {
            int argumentIndex = ((FollowToArgumentType) returnType).argumentIndex;
            return argumentTypes.get(argumentIndex);
        } else {
            return returnType;
        }
    }

    private static void requireAnyDataTypeAccepts(@Nullable ComputeSignature computeSignature,
            AnyDataType sigType, DataType expressionType, List<Expression> arguments) {
        if (!sigType.acceptsType(expressionType)) {
            SearchSignature.throwCanNotFoundFunctionException(
                    computeSignature != null ? computeSignature.getName() : sigType.simpleString(), arguments);
        }
    }

    private static DataType replaceAnyDataTypeWithOutIndex(@Nullable ComputeSignature computeSignature,
            DataType sigType, DataType expressionType, List<Expression> arguments) {
        if (expressionType instanceof NullType) {
            if (sigType instanceof ArrayType) {
                return ArrayType.of(replaceAnyDataTypeWithOutIndex(computeSignature,
                        ((ArrayType) sigType).getItemType(), NullType.INSTANCE, arguments));
            } else if (sigType instanceof MapType) {
                return MapType.of(
                        replaceAnyDataTypeWithOutIndex(computeSignature, ((MapType) sigType).getKeyType(),
                                NullType.INSTANCE, arguments),
                        replaceAnyDataTypeWithOutIndex(computeSignature, ((MapType) sigType).getValueType(),
                                NullType.INSTANCE, arguments));
            } else if (sigType instanceof StructType) {
                // TODO: do not support struct type now
                // throw new AnalysisException("do not support struct type now");
                return sigType;
            } else {
                if (sigType instanceof AnyDataType
                        && ((AnyDataType) sigType).getIndex() == AnyDataType.INDEX_OF_INSTANCE_WITHOUT_INDEX) {
                    requireAnyDataTypeAccepts(computeSignature, (AnyDataType) sigType, expressionType, arguments);
                    return expressionType;
                }
                return sigType;
            }
        } else if (sigType instanceof ArrayType && expressionType instanceof ArrayType) {
            return ArrayType.of(replaceAnyDataTypeWithOutIndex(computeSignature,
                    ((ArrayType) sigType).getItemType(), ((ArrayType) expressionType).getItemType(), arguments));
        } else if (sigType instanceof MapType && expressionType instanceof MapType) {
            return MapType.of(
                    replaceAnyDataTypeWithOutIndex(computeSignature,
                            ((MapType) sigType).getKeyType(), ((MapType) expressionType).getKeyType(), arguments),
                    replaceAnyDataTypeWithOutIndex(computeSignature,
                            ((MapType) sigType).getValueType(), ((MapType) expressionType).getValueType(), arguments));
        } else if (sigType instanceof StructType && expressionType instanceof StructType) {
            // TODO: do not support struct type now
            // throw new AnalysisException("do not support struct type now");
            return sigType;
        } else {
            if (sigType instanceof AnyDataType
                    && ((AnyDataType) sigType).getIndex() == AnyDataType.INDEX_OF_INSTANCE_WITHOUT_INDEX) {
                requireAnyDataTypeAccepts(computeSignature, (AnyDataType) sigType, expressionType, arguments);
                return expressionType;
            }
            return sigType;
        }
    }

    private static void collectAnyDataType(@Nullable ComputeSignature computeSignature, DataType sigType,
            DataType expressionType, Map<Integer, List<DataType>> indexToArgumentTypes, List<Expression> arguments) {
        if (expressionType instanceof NullType) {
            if (sigType instanceof ArrayType) {
                collectAnyDataType(computeSignature, ((ArrayType) sigType).getItemType(), NullType.INSTANCE,
                        indexToArgumentTypes, arguments);
            } else if (sigType instanceof MapType) {
                collectAnyDataType(computeSignature, ((MapType) sigType).getKeyType(), NullType.INSTANCE,
                        indexToArgumentTypes, arguments);
                collectAnyDataType(computeSignature, ((MapType) sigType).getValueType(), NullType.INSTANCE,
                        indexToArgumentTypes, arguments);
            } else if (sigType instanceof StructType) {
                // TODO: do not support struct type now
                // throw new AnalysisException("do not support struct type now");
            } else {
                addIndexedAnyDataType(computeSignature, sigType, expressionType, indexToArgumentTypes, arguments);
            }
        } else if (sigType instanceof ArrayType && expressionType instanceof ArrayType) {
            collectAnyDataType(computeSignature, ((ArrayType) sigType).getItemType(),
                    ((ArrayType) expressionType).getItemType(), indexToArgumentTypes, arguments);
        } else if (sigType instanceof MapType && expressionType instanceof MapType) {
            collectAnyDataType(computeSignature, ((MapType) sigType).getKeyType(),
                    ((MapType) expressionType).getKeyType(), indexToArgumentTypes, arguments);
            collectAnyDataType(computeSignature, ((MapType) sigType).getValueType(),
                    ((MapType) expressionType).getValueType(), indexToArgumentTypes, arguments);
        } else if (sigType instanceof StructType && expressionType instanceof StructType) {
            // TODO: do not support struct type now
            // throw new AnalysisException("do not support struct type now");
        } else {
            addIndexedAnyDataType(computeSignature, sigType, expressionType, indexToArgumentTypes, arguments);
        }
    }

    private static void addIndexedAnyDataType(@Nullable ComputeSignature computeSignature, DataType sigType,
            DataType expressionType, Map<Integer, List<DataType>> indexToArgumentTypes, List<Expression> arguments) {
        if (sigType instanceof AnyDataType && ((AnyDataType) sigType).getIndex() >= 0) {
            AnyDataType anyType = (AnyDataType) sigType;
            requireAnyDataTypeAccepts(computeSignature, anyType, expressionType, arguments);
            List<DataType> dataTypes = indexToArgumentTypes.computeIfAbsent(
                    anyType.getIndex(), i -> Lists.newArrayList());
            dataTypes.add(expressionType);
        }
    }

    private static void collectFollowToAnyDataType(DataType sigType, DataType expressionType,
            Map<Integer, List<DataType>> indexToArgumentTypes, Set<Integer> allNullTypeIndex) {
        if (expressionType instanceof NullType) {
            if (sigType instanceof ArrayType) {
                collectFollowToAnyDataType(((ArrayType) sigType).getItemType(),
                        NullType.INSTANCE, indexToArgumentTypes, allNullTypeIndex);
            } else if (sigType instanceof MapType) {
                collectFollowToAnyDataType(((MapType) sigType).getKeyType(),
                        NullType.INSTANCE, indexToArgumentTypes, allNullTypeIndex);
                collectFollowToAnyDataType(((MapType) sigType).getValueType(),
                        NullType.INSTANCE, indexToArgumentTypes, allNullTypeIndex);
            } else if (sigType instanceof StructType) {
                // TODO: do not support struct type now
                // throw new AnalysisException("do not support struct type now");
            } else {
                if (sigType instanceof FollowToAnyDataType
                        && allNullTypeIndex.contains(((FollowToAnyDataType) sigType).getIndex())) {
                    List<DataType> dataTypes = indexToArgumentTypes.computeIfAbsent(
                            ((FollowToAnyDataType) sigType).getIndex(), i -> Lists.newArrayList());
                    dataTypes.add(expressionType);
                }
            }
        } else if (sigType instanceof ArrayType && expressionType instanceof ArrayType) {
            collectFollowToAnyDataType(((ArrayType) sigType).getItemType(),
                    ((ArrayType) expressionType).getItemType(), indexToArgumentTypes, allNullTypeIndex);
        } else if (sigType instanceof MapType && expressionType instanceof MapType) {
            collectFollowToAnyDataType(((MapType) sigType).getKeyType(),
                    ((MapType) expressionType).getKeyType(), indexToArgumentTypes, allNullTypeIndex);
            collectFollowToAnyDataType(((MapType) sigType).getValueType(),
                    ((MapType) expressionType).getValueType(), indexToArgumentTypes, allNullTypeIndex);
        } else if (sigType instanceof StructType && expressionType instanceof StructType) {
            // TODO: do not support struct type now
            // throw new AnalysisException("do not support struct type now");
        } else {
            if (sigType instanceof FollowToAnyDataType
                    && allNullTypeIndex.contains(((FollowToAnyDataType) sigType).getIndex())) {
                List<DataType> dataTypes = indexToArgumentTypes.computeIfAbsent(
                        ((FollowToAnyDataType) sigType).getIndex(), i -> Lists.newArrayList());
                dataTypes.add(expressionType);
            }
        }
    }

    private static DataType replaceAnyDataType(DataType dataType,
            Map<Integer, Optional<DataType>> indexToCommonTypes) {
        if (dataType instanceof ArrayType) {
            return ArrayType.of(replaceAnyDataType(((ArrayType) dataType).getItemType(), indexToCommonTypes));
        } else if (dataType instanceof MapType) {
            return MapType.of(replaceAnyDataType(((MapType) dataType).getKeyType(), indexToCommonTypes),
                    replaceAnyDataType(((MapType) dataType).getValueType(), indexToCommonTypes));
        } else if (dataType instanceof StructType) {
            // TODO: do not support struct type now
            // throw new AnalysisException("do not support struct type now");
            return dataType;
        } else {
            if (dataType instanceof AnyDataType && ((AnyDataType) dataType).getIndex() >= 0) {
                Optional<DataType> optionalDataType = indexToCommonTypes.get(((AnyDataType) dataType).getIndex());
                if (optionalDataType != null && optionalDataType.isPresent()) {
                    return optionalDataType.get();
                }
            } else if (dataType instanceof FollowToAnyDataType) {
                Optional<DataType> optionalDataType = indexToCommonTypes.get(
                        ((FollowToAnyDataType) dataType).getIndex());
                if (optionalDataType != null && optionalDataType.isPresent()) {
                    return optionalDataType.get();
                }
            }
            return dataType;
        }
    }

    /** implementFollowToAnyDataType */
    public static FunctionSignature implementAnyDataTypeWithOutIndex(
            FunctionSignature signature, List<Expression> arguments) {
        return implementAnyDataTypeWithOutIndex(null, signature, arguments);
    }

    /** implementFollowToAnyDataType */
    public static FunctionSignature implementAnyDataTypeWithOutIndex(
            @Nullable ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments) {
        return implementAnyDataTypeWithOutIndexInternal(computeSignature, signature, arguments, true);
    }

    /** implementFollowToAnyDataType without legacy date/datetime V2 promotion */
    public static FunctionSignature implementAnyDataTypeWithOutIndexNoLegacyDateUpgrade(
            FunctionSignature signature, List<Expression> arguments) {
        return implementAnyDataTypeWithOutIndexInternal(null, signature, arguments, false);
    }

    private static FunctionSignature implementAnyDataTypeWithOutIndexInternal(
            @Nullable ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments,
            boolean upgradeLegacyDate) {
        List<DataType> newArgTypes = Lists.newArrayListWithCapacity(arguments.size());
        for (int i = 0; i < arguments.size(); i++) {
            DataType sigType = signatureArgType(signature, i);
            DataType expressionType = arguments.get(i).getDataType();
            if (upgradeLegacyDate) {
                sigType = upgradeLegacyDateType(sigType);
            }
            newArgTypes.add(replaceAnyDataTypeWithOutIndex(computeSignature, sigType, expressionType, arguments));
        }
        return signature.withArgumentTypes(signature.hasVarArgs, newArgTypes);
    }

    /** implementFollowToAnyDataType */
    public static FunctionSignature implementAnyDataTypeWithIndex(
            FunctionSignature signature, List<Expression> arguments) {
        return implementAnyDataTypeWithIndex(null, signature, arguments);
    }

    /** implementFollowToAnyDataType */
    public static FunctionSignature implementAnyDataTypeWithIndex(
            @Nullable ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments) {
        return implementAnyDataTypeWithIndexInternal(computeSignature, signature, arguments, true);
    }

    /** implementFollowToAnyDataType without legacy date/datetime V2 promotion */
    public static FunctionSignature implementAnyDataTypeWithIndexNoLegacyDateUpgrade(
            FunctionSignature signature, List<Expression> arguments) {
        return implementAnyDataTypeWithIndexInternal(null, signature, arguments, false);
    }

    private static FunctionSignature implementAnyDataTypeWithIndexInternal(
            @Nullable ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments,
            boolean upgradeLegacyDate) {
        // collect all any data type with index
        Map<Integer, List<DataType>> indexToArgumentTypes = Maps.newHashMap();
        Map<Integer, Optional<DataType>> indexToCommonTypes = Maps.newHashMap();
        for (int i = 0; i < arguments.size(); i++) {
            DataType sigType = signatureArgType(signature, i);
            DataType expressionType = arguments.get(i).getDataType();
            collectAnyDataType(computeSignature, sigType, expressionType, indexToArgumentTypes, arguments);
        }
        // if all any data type's expression is NULL, we should use follow to any data type to do type coercion
        Set<Integer> allNullTypeIndex = Sets.newHashSetWithExpectedSize(indexToArgumentTypes.size());
        for (Entry<Integer, List<DataType>> entry : indexToArgumentTypes.entrySet()) {
            boolean allIsNullType = true;
            for (DataType dataType : entry.getValue()) {
                if (!(dataType instanceof NullType)) {
                    allIsNullType = false;
                    break;
                }
            }
            if (allIsNullType) {
                allNullTypeIndex.add(entry.getKey());
            }
        }
        if (!allNullTypeIndex.isEmpty()) {
            for (int i = 0; i < arguments.size(); i++) {
                DataType sigType;
                if (i >= signature.argumentsTypes.size()) {
                    sigType = signature.getVarArgType().orElseThrow(
                            () -> new IllegalStateException("function arity not match with signature"));
                } else {
                    sigType = signature.argumentsTypes.get(i);
                }
                DataType expressionType = arguments.get(i).getDataType();
                collectFollowToAnyDataType(sigType, expressionType, indexToArgumentTypes, allNullTypeIndex);
            }
        }

        // get all common type for any data type
        for (Map.Entry<Integer, List<DataType>> dataTypes : indexToArgumentTypes.entrySet()) {
            Optional<DataType> dataType = GlobalVariable.enableNewTypeCoercionBehavior
                    ? TypeCoercionUtils.findWiderCommonType(dataTypes.getValue(), false, true)
                    : TypeCoercionUtils.findWiderCommonTypeForComparison(dataTypes.getValue());
            if (upgradeLegacyDate && !dataType.isPresent()) {
                throw new AnalysisException("Cannot find a common type for indexed ANY arguments: "
                        + dataTypes.getValue());
            }
            indexToCommonTypes.put(dataTypes.getKey(), dataType);
        }

        // replace any data type and follow to any data type with real data type
        List<DataType> newArgTypes = Lists.newArrayListWithCapacity(signature.argumentsTypes.size());
        for (DataType sigType : signature.argumentsTypes) {
            if (upgradeLegacyDate) {
                sigType = upgradeLegacyDateType(sigType);
            }
            newArgTypes.add(replaceAnyDataType(sigType, indexToCommonTypes));
        }
        signature = signature.withArgumentTypes(signature.hasVarArgs, newArgTypes);
        DataType returnType = replaceAnyDataType(signature.returnType, indexToCommonTypes);
        signature = signature.withReturnType(returnType);
        return signature;
    }

    private static DataType signatureArgType(FunctionSignature signature, int argIndex) {
        if (argIndex >= signature.argumentsTypes.size()) {
            return signature.getVarArgType().orElseThrow(
                    () -> new AnalysisException("function arity not match with signature"));
        }
        return signature.argumentsTypes.get(argIndex);
    }

    private static DataType upgradeLegacyDateType(DataType sigType) {
        if (sigType.isDateType()) {
            // Legacy DateType -> DateV2Type
            return DateV2Type.INSTANCE;
        } else if (sigType.isDateTimeType()) {
            // Legacy DateTimeType -> DateTimeV2Type
            return DateTimeV2Type.SYSTEM_DEFAULT;
        }
        return sigType;
    }

    public static FunctionSignature normalizeDecimalV2(
            FunctionSignature signature, List<Expression> arguments) {
        if ((signature.returnType instanceof DecimalV2Type && signature.returnType != DecimalV2Type.SYSTEM_DEFAULT)) {
            return signature.withReturnType(DecimalV2Type.SYSTEM_DEFAULT);
        }
        return signature;
    }

    /** computePrecision */
    public static FunctionSignature computePrecision(
            ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments) {
        if (computeSignature instanceof DateTimeWithPrecision) {
            return signature;
        }
        if (computeSignature instanceof ComputePrecision) {
            return ((ComputePrecision) computeSignature).computePrecision(signature);
        }

        boolean hasTimeScale = false;
        boolean hasDecimalV3Type = false;
        for (DataType argumentType : signature.argumentsTypes) {
            hasTimeScale |= TypeCoercionUtils.hasAdjustableTimeScale(argumentType);
            hasDecimalV3Type |= TypeCoercionUtils.hasDecimalV3Type(argumentType);
        }
        if (hasTimeScale) {
            signature = defaultTimePrecisionPromotion(signature, arguments);
        }
        if (hasDecimalV3Type) {
            // do decimal v3 precision
            signature = defaultDecimalV3PrecisionPromotion(signature, arguments);
        }
        return signature;
    }

    /** ensureNestedNullableOfArray */
    public static FunctionSignature ensureNestedNullableOfArray(FunctionSignature signature,
            List<Expression> arguments) {
        if (!(signature.returnType instanceof ArrayType)) {
            return signature;
        }
        ArrayType arrayType = (ArrayType) signature.returnType;
        return signature.withReturnType(ArrayType.of(arrayType.getItemType()));
    }

    // For temporal types with adjustable precision,
    // we will promote the precision of the type to the maximum precision of all arguments
    private static FunctionSignature defaultTimePrecisionPromotion(FunctionSignature signature,
            List<Expression> arguments) {
        int finalTypeScale = -1;
        for (int i = 0; i < arguments.size(); i++) {
            DataType targetType; // type of signature_args[i]
            if (i >= signature.argumentsTypes.size()) {
                Preconditions.checkState(signature.getVarArgType().isPresent(),
                        "argument size larger than signature");
                targetType = signature.getVarArgType().get();
            } else {
                targetType = signature.getArgType(i);
            }
            Expression argument = arguments.get(i);
            // Pair each temporal target with its source in one traversal of the nested type tree.
            List<Pair<AdjustableScaleTimeType, DataType>> temporalSlots = extractBySignature(
                    AdjustableScaleTimeType.class, targetType, argument.getDataType(),
                    (sig, arg) -> Pair.of((AdjustableScaleTimeType) sig, arg));
            for (Pair<AdjustableScaleTimeType, DataType> slot : temporalSlots) {
                int targetScale;
                if (argument instanceof StringLikeLiteral) {
                    targetScale = slot.first.forTypeFromString((StringLikeLiteral) argument).getScale();
                } else {
                    targetScale = slot.first.scaleTypeForType(slot.second).getScale();
                }
                finalTypeScale = Math.max(finalTypeScale, targetScale);
            }
        }

        // Fixed-scale temporal types do not participate in precision promotion.
        if (finalTypeScale < 0) {
            return signature;
        }
        // promote the precision of return type
        ImmutableList.Builder<DataType> newArgTypesBuilder = ImmutableList.builderWithExpectedSize(signature.arity);
        for (DataType signatureArgType : signature.argumentsTypes) {
            newArgTypesBuilder.add(TypeCoercionUtils.replaceTimesWithTargetPrecision(signatureArgType, finalTypeScale));
        }
        List<DataType> newArgTypes = newArgTypesBuilder.build();
        signature = signature.withArgumentTypes(signature.hasVarArgs, newArgTypes);
        if (signature.returnType instanceof AdjustableScaleTimeType
                || signature.returnType instanceof ComplexDataType) {
            signature = signature.withReturnType(
                    TypeCoercionUtils.replaceTimesWithTargetPrecision(signature.returnType, finalTypeScale));
        }
        return signature;
    }

    private static FunctionSignature defaultDecimalV3PrecisionPromotion(
            FunctionSignature signature, List<Expression> arguments) {
        DecimalV3Type finalType = null;
        for (int i = 0; i < arguments.size(); i++) {
            DataType targetType;
            if (i >= signature.argumentsTypes.size()) {
                Preconditions.checkState(signature.getVarArgType().isPresent(),
                        "argument size larger than signature");
                targetType = signature.getVarArgType().get();
            } else {
                targetType = signature.getArgType(i);
            }
            List<DataType> argTypes = extractArgumentTypeBySignature(DecimalV3Type.class, targetType,
                    arguments.get(i).getDataType());
            if (argTypes.isEmpty()) {
                continue;
            }

            for (DataType argType : argTypes) {
                Expression arg = TypeCoercionUtils.forTypeInference(arguments.get(i));
                DecimalV3Type decimalV3Type;
                if (arg.isLiteral() && arg.getDataType().isIntegralType()) {
                    // create decimalV3 with minimum scale enough to hold the integral literal
                    decimalV3Type = DecimalV3Type.createDecimalV3Type(new BigDecimal(((Literal) arg).getStringValue()));
                } else {
                    decimalV3Type = DecimalV3Type.forType(argType);
                }
                if (finalType == null) {
                    finalType = decimalV3Type;
                } else {
                    finalType = (DecimalV3Type) DecimalV3Type.widerDecimalV3Type(finalType, decimalV3Type, false);
                }
            }
        }
        DecimalV3Type argType = finalType;
        if (finalType == null) {
            return signature;
        }
        List<DataType> newArgTypes = signature.argumentsTypes.stream()
                .map(at -> TypeCoercionUtils.replaceDecimalV3WithTarget(at, argType))
                .collect(Collectors.toList());
        signature = signature.withArgumentTypes(signature.hasVarArgs, newArgTypes);
        if (signature.returnType instanceof DecimalV3Type
                && ((DecimalV3Type) signature.returnType).getPrecision() <= 0) {
            signature = signature.withReturnType(argType);
        }
        return signature;
    }

    private static List<DataType> extractArgumentTypeBySignature(Class<?> targetType,
            DataType signatureType, DataType argumentType) {
        return extractBySignature(targetType, signatureType, argumentType, (sig, arg) -> arg);
    }

    // Traverse aligned type slots and apply the picker wherever the signature matches the target capability.
    private static <T> List<T> extractBySignature(Class<?> targetType,
            DataType signatureType, DataType argumentType, BiFunction<DataType, DataType, T> pick) {
        if (targetType.isAssignableFrom(signatureType.getClass())) {
            return Lists.newArrayList(pick.apply(signatureType, argumentType));
        } else if (signatureType instanceof ArrayType) {
            if (argumentType instanceof NullType) {
                return extractBySignature(targetType, ((ArrayType) signatureType).getItemType(),
                        argumentType, pick);
            } else if (argumentType instanceof ArrayType) {
                return extractBySignature(targetType, ((ArrayType) signatureType).getItemType(),
                        ((ArrayType) argumentType).getItemType(), pick);
            } else {
                return Lists.newArrayList();
            }
        } else if (signatureType instanceof MapType) {
            if (argumentType instanceof NullType) {
                List<T> ret = extractBySignature(targetType, ((MapType) signatureType).getKeyType(),
                        argumentType, pick);
                ret.addAll(extractBySignature(targetType, ((MapType) signatureType).getValueType(),
                        argumentType, pick));
                return ret;
            } else if (argumentType instanceof MapType) {
                List<T> ret = extractBySignature(targetType, ((MapType) signatureType).getKeyType(),
                        ((MapType) argumentType).getKeyType(), pick);
                ret.addAll(extractBySignature(targetType, ((MapType) signatureType).getValueType(),
                        ((MapType) argumentType).getValueType(), pick));
                return ret;
            } else {
                return Lists.newArrayList();
            }
        } else if (signatureType instanceof StructType) {
            // TODO: do not support struct type now
            return Lists.newArrayList();
        } else {
            return Lists.newArrayList();
        }
    }

    static class ComputeSignatureChain {
        private final ResponsibilityChain<SignatureContext> computeChain;

        public ComputeSignatureChain(
                ResponsibilityChain<SignatureContext> computeChain) {
            this.computeChain = computeChain;
        }

        public static ComputeSignatureChain from(
                ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments) {
            return new ComputeSignatureChain(ResponsibilityChain.from(
                    new SignatureContext(computeSignature, signature, arguments)));
        }

        public ComputeSignatureChain then(
                BiFunction<FunctionSignature, List<Expression>, FunctionSignature> computeFunction) {
            computeChain.then(ctx -> new SignatureContext(ctx.computeSignature,
                    computeFunction.apply(ctx.signature, ctx.arguments), ctx.arguments));
            return this;
        }

        public ComputeSignatureChain then(
                TripleFunction<ComputeSignature, FunctionSignature, List<Expression>,
                        FunctionSignature> computeFunction) {
            computeChain.then(ctx -> new SignatureContext(ctx.computeSignature,
                    computeFunction.apply(ctx.computeSignature, ctx.signature, ctx.arguments), ctx.arguments));
            return this;
        }

        public FunctionSignature get() {
            return computeChain.get().signature;
        }
    }

    static class SignatureContext {
        ComputeSignature computeSignature;
        FunctionSignature signature;
        List<Expression> arguments;

        public SignatureContext(
                ComputeSignature computeSignature, FunctionSignature signature, List<Expression> arguments) {
            this.computeSignature = computeSignature;
            this.signature = signature;
            this.arguments = arguments;
        }
    }
}
