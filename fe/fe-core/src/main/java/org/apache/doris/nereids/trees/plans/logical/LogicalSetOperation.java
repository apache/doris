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

package org.apache.doris.nereids.trees.plans.logical;

import org.apache.doris.catalog.ScalarType;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.memo.GroupExpression;
import org.apache.doris.nereids.properties.LogicalProperties;
import org.apache.doris.nereids.rules.rewrite.PushProjectThroughUnion;
import org.apache.doris.nereids.trees.expressions.Alias;
import org.apache.doris.nereids.trees.expressions.Cast;
import org.apache.doris.nereids.trees.expressions.ExprId;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.NamedExpression;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.expressions.SlotReference;
import org.apache.doris.nereids.trees.expressions.StatementScopeIdGenerator;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.PlanType;
import org.apache.doris.nereids.trees.plans.algebra.SetOperation;
import org.apache.doris.nereids.trees.plans.visitor.PlanVisitor;
import org.apache.doris.nereids.types.ArrayType;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.DecimalV3Type;
import org.apache.doris.nereids.types.MapType;
import org.apache.doris.nereids.types.StructField;
import org.apache.doris.nereids.types.StructType;
import org.apache.doris.nereids.types.VariantType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.nereids.util.TypeCoercionUtils;
import org.apache.doris.qe.GlobalVariable;
import org.apache.doris.qe.SessionVariable;

import com.google.common.collect.ImmutableList;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Logical SetOperation.
 * The type can have any number of children.
 * After parse, there will only be two children.
 * But after rewriting rules such as merging of the same nodes and elimination of oneRowRelation,
 * there will be multiple or no children.
 * <p>
 * eg: select k1, k2 from t1 union select 1, 2 union select d1, d2 from t2;
 */
public abstract class LogicalSetOperation extends AbstractLogicalPlan
        implements SetOperation, OutputSavePoint, ProjectProcessor {

    // eg value: qualifier:DISTINCT
    protected final Qualifier qualifier;
    // The newly created output column, used to display the output.
    // eg value: outputs:[k1, k2]
    protected final List<NamedExpression> outputs;
    protected final List<List<SlotReference>> regularChildrenOutputs;

    public LogicalSetOperation(PlanType planType, Qualifier qualifier, List<Plan> children) {
        super(planType, children);
        this.qualifier = qualifier;
        this.outputs = ImmutableList.of();
        this.regularChildrenOutputs = ImmutableList.of();
    }

    /**
     * constructor
     */
    public LogicalSetOperation(PlanType planType, Qualifier qualifier,
            List<NamedExpression> outputs, List<List<SlotReference>> regularChildrenOutputs, List<Plan> children) {
        this(planType, qualifier, outputs, regularChildrenOutputs, Optional.empty(),
                Optional.empty(), children);
    }

    /**
     * constr
     */
    public LogicalSetOperation(PlanType planType, Qualifier qualifier, List<NamedExpression> outputs,
            List<List<SlotReference>> regularChildrenOutputs,
            Optional<GroupExpression> groupExpression, Optional<LogicalProperties> logicalProperties,
            List<Plan> children) {
        super(planType, groupExpression, logicalProperties, children.toArray(new Plan[0]));
        this.qualifier = qualifier;
        this.outputs = ImmutableList.copyOf(outputs);
        this.regularChildrenOutputs = ImmutableList.copyOf(regularChildrenOutputs);
        //if (SessionVariable.isFeDebug()) {
        //    checkOutputs(outputs, regularChildrenOutputs)
        //            .ifPresent(msg -> SessionVariable.throwAnalysisExceptionWhenFeDebug(msg));
        //}
    }

    // check every slot in outputs has its counterpart in regularChildrenOutputs, and they have the same data type.
    private Optional<String> checkOutputs(List<NamedExpression> outputs,
                               List<List<SlotReference>> regularChildrenOutputs) {
        if (!regularChildrenOutputs.isEmpty() && !outputs.isEmpty()) {
            for (List<SlotReference> childOutput : regularChildrenOutputs) {
                if (outputs.size() != childOutput.size()) {
                    return Optional.of("regularChildrenOutputs size error: regularOutput "
                            + childOutput + " output: " + outputs);
                }
                for (int i = 0; i < childOutput.size(); i++) {
                    DataType outputDataType = outputs.get(i).getDataType();
                    boolean outputNullable = outputs.get(i).nullable();
                    String outputInfo = outputNullable ? "+" : "-" + outputDataType;
                    DataType childDataType = childOutput.get(i).getDataType();
                    boolean childNullable = childOutput.get(i).nullable();
                    String childInfo = childNullable ? "+" : "-" + childDataType;
                    if (!outputDataType.equals(childDataType)
                            || outputNullable != childNullable) {
                        return Optional.of("regularChildrenOutputs data type is different from output. "
                                + "regularOutput slot: " + childOutput.get(i)
                                + "[" + childInfo + "], output: " + outputs.get(i) + "[" + outputInfo + "]");
                    }
                }
            }
        }
        return Optional.empty();
    }

    public List<List<SlotReference>> getRegularChildrenOutputs() {
        return regularChildrenOutputs;
    }

    @Override
    public boolean hasUnboundExpression() {
        return outputs.isEmpty();
    }

    @Override
    public List<Slot> computeOutput() {
        return outputs.stream()
                .map(NamedExpression::toSlot)
                .collect(ImmutableList.toImmutableList());
    }

    public List<List<NamedExpression>> collectChildrenProjections() {
        return castCommonDataTypeOutputs();
    }

    /**
     * Generate new output for SetOperation.
     */
    public List<NamedExpression> buildNewOutputs() {
        List<Slot> slots = resetNullableForLeftOutputs();
        ImmutableList.Builder<NamedExpression> newOutputs = ImmutableList.builderWithExpectedSize(slots.size());

        for (int i = 0; i < slots.size(); i++) {
            Slot slot = slots.get(i);
            ExprId exprId = i < outputs.size() ? outputs.get(i).getExprId() : StatementScopeIdGenerator.newExprId();
            DataType outputType = slot.getDataType() instanceof VariantType
                    ? VariantType.INSTANCE : slot.getDataType();
            newOutputs.add(
                    new SlotReference(exprId, slot.toSql(), outputType, slot.nullable(), ImmutableList.of())
            );
        }
        return newOutputs.build();
    }

    // If the right child is nullable, need to ensure that the left child is also nullable
    private List<Slot> resetNullableForLeftOutputs() {
        int rightChildOutputSize = child(1).getOutput().size();
        ImmutableList.Builder<Slot> resetNullableForLeftOutputs
                = ImmutableList.builderWithExpectedSize(rightChildOutputSize);
        for (int i = 0; i < rightChildOutputSize; ++i) {
            if (child(1).getOutput().get(i).nullable() && !child(0).getOutput().get(i).nullable()) {
                resetNullableForLeftOutputs.add(child(0).getOutput().get(i).withNullable(true));
            } else {
                resetNullableForLeftOutputs.add(child(0).getOutput().get(i));
            }
        }
        return resetNullableForLeftOutputs.build();
    }

    private List<List<NamedExpression>> castCommonDataTypeOutputs() {
        int childOutputSize = child(0).getOutput().size();
        ImmutableList.Builder<NamedExpression> newLeftOutputs = ImmutableList.builderWithExpectedSize(
                childOutputSize);
        ImmutableList.Builder<NamedExpression> newRightOutputs = ImmutableList.builderWithExpectedSize(
                childOutputSize
        );
        // Ensure that the output types of the left and right children are consistent and expand upward.
        for (int i = 0; i < childOutputSize; ++i) {
            Slot left = child(0).getOutput().get(i);
            Slot right = child(1).getOutput().get(i);
            DataType compatibleType;
            try {
                compatibleType = getAssignmentCompatibleType(left.getDataType(), right.getDataType());
            } catch (Exception e) {
                throw new AnalysisException(
                        "Can not find compatible type for " + left + " and " + right + ", " + e.getMessage());
            }
            Expression newLeft = TypeCoercionUtils.castForCommonTypeWithExactTarget(
                    left, compatibleType);
            Expression newRight = TypeCoercionUtils.castForCommonTypeWithExactTarget(
                    right, compatibleType);
            if (newLeft instanceof Cast) {
                newLeft = new Alias(newLeft, left.getName());
            }
            if (newRight instanceof Cast) {
                newRight = new Alias(newRight, right.getName());
            }
            newLeftOutputs.add((NamedExpression) newLeft);
            newRightOutputs.add((NamedExpression) newRight);
        }

        return ImmutableList.of(newLeftOutputs.build(), newRightOutputs.build());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        LogicalSetOperation that = (LogicalSetOperation) o;
        return qualifier == that.qualifier && Objects.equals(outputs, that.outputs)
                && Objects.equals(regularChildrenOutputs, that.regularChildrenOutputs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(qualifier, outputs, regularChildrenOutputs);
    }

    @Override
    public <R, C> R accept(PlanVisitor<R, C> visitor, C context) {
        return visitor.visitLogicalSetOperation(this, context);
    }

    @Override
    public List<? extends Expression> getExpressions() {
        return regularChildrenOutputs.stream().flatMap(List::stream).collect(ImmutableList.toImmutableList());
    }

    @Override
    public Qualifier getQualifier() {
        return qualifier;
    }

    @Override
    public List<SlotReference> getRegularChildOutput(int i) {
        return regularChildrenOutputs.get(i);
    }

    @Override
    public List<NamedExpression> getOutputs() {
        return outputs;
    }

    public abstract LogicalSetOperation withChildrenAndTheirOutputs(
            List<Plan> children, List<List<SlotReference>> childrenOutputs);

    public abstract LogicalSetOperation withNewOutputs(List<NamedExpression> newOutputs);

    @Override
    public int getArity() {
        return children.size();
    }

    /** getAssignmentCompatibleType */
    public static DataType getAssignmentCompatibleType(DataType left, DataType right) {
        if (GlobalVariable.enableNewTypeCoercionBehavior) {
            Optional<DataType> commonType = TypeCoercionUtils.findWiderTypeForTwo(left, right, false, true);
            if (commonType.isPresent()) {
                return commonType.get();
            }
            throw new AnalysisException("Can not find assignment compatible type between "
                    + left + " and " + right + "in set operation");
        } else {
            return getAssignmentCompatibleTypeLegacy(left, right);
        }
    }

    private static DataType getAssignmentCompatibleTypeLegacy(DataType left, DataType right) {
        if (left.isNullType()) {
            return right;
        }
        if (right.isNullType()) {
            return left;
        }
        if (left.equals(right)) {
            return left;
        }
        if (left instanceof ArrayType && right instanceof ArrayType) {
            return ArrayType.of(getAssignmentCompatibleType(
                    ((ArrayType) left).getItemType(), ((ArrayType) right).getItemType()));
        }
        if (left instanceof MapType && right instanceof MapType) {
            return MapType.of(
                    getAssignmentCompatibleType(((MapType) left).getKeyType(), ((MapType) right).getKeyType()),
                    getAssignmentCompatibleType(((MapType) left).getValueType(), ((MapType) right).getValueType()));
        }
        if (left instanceof StructType && right instanceof StructType) {
            List<StructField> leftFields = ((StructType) left).getFields();
            List<StructField> rightFields = ((StructType) right).getFields();
            if (leftFields.size() != rightFields.size()) {
                throw new AnalysisException(
                        "could not get common type for two different struct type " + left + ", " + right);
            }
            ImmutableList.Builder<StructField> commonFields = ImmutableList.builder();
            for (int i = 0; i < leftFields.size(); i++) {
                DataType commonType = getAssignmentCompatibleType(
                        leftFields.get(i).getDataType(), rightFields.get(i).getDataType());
                // Legacy set operations need a nullable common child whenever coercing either
                // input can itself produce NULL, even if both source fields are declared required.
                boolean nullable = leftFields.get(i).isNullable() || rightFields.get(i).isNullable()
                        || TypeCoercionUtils.castMayProduceNull(leftFields.get(i).getDataType(), commonType)
                        || TypeCoercionUtils.castMayProduceNull(rightFields.get(i).getDataType(), commonType);
                StructField commonField = leftFields.get(i).withDataTypeAndNullable(commonType, nullable);
                commonFields.add(commonField);
            }
            return new StructType(commonFields.build());
        }
        boolean enableDecimal256 = SessionVariable.getEnableDecimal256();
        Optional<DataType> opDataType = TypeCoercionUtils.findCommonPrimitiveTypeForCaseWhen(left, right);
        if (!opDataType.isPresent()) {
            throw new AnalysisException("Cannot find common type for set operation");
        }
        DataType resultType = opDataType.get();
        if (resultType.isDecimalV3Type()) {
            DecimalV3Type decimalV3Type = (DecimalV3Type) resultType;
            int oldPrecision = decimalV3Type.getPrecision();
            int oldScale = decimalV3Type.getScale();
            int integerPart = oldPrecision - oldScale;
            int maxPrecision = enableDecimal256 ? ScalarType.MAX_DECIMAL256_PRECISION
                    : ScalarType.MAX_DECIMAL128_PRECISION;
            if (oldPrecision > maxPrecision) {
                int newScale = maxPrecision - integerPart;
                resultType = DecimalV3Type.createDecimalV3Type(maxPrecision, newScale < 0 ? 0 : newScale);
            }
        }
        return resultType;
    }

    @Override
    public boolean canProcessProject(List<NamedExpression> parentProjects) {
        return PushProjectThroughUnion.canPushProject(parentProjects, this);
    }

    @Override
    public Optional<Plan> processProject(List<NamedExpression> parentProjects) {
        return Optional.of(PushProjectThroughUnion.doPushProject(parentProjects, this));
    }

    /**
     * Push down expression past SetOperation to a specific child.
     *
     * This method maps the expression from the SetOperation's output slots
     * to the corresponding child's output slots.
     *
     * Example:
     * SetOperation outputs: [x, y]
     * Child 0 outputs (regularChildrenOutputs[0]): [a, b]
     * Child 1 outputs (regularChildrenOutputs[1]): [c, d]
     *
     * If expression is "x + 1":
     * - For childIdx=0, return "a + 1"
     * - For childIdx=1, return "c + 1"
     *
     * @param expression the expression to push down
     * @param childIdx   the index of the child to push down to
     * @return the rewritten expression for the child, or null if childIdx is out of
     *         bounds
     */
    public Expression pushDownExpressionPastSetOperator(Expression expression, int childIdx) {
        // Check if childIdx is valid
        if (childIdx < 0 || childIdx >= regularChildrenOutputs.size()) {
            return null;
        }

        // Build mapping from SetOperation output slots to child output slots
        java.util.HashMap<Slot, Expression> slotMapping = new java.util.HashMap<>();
        List<SlotReference> childOutputs = regularChildrenOutputs.get(childIdx);

        // Map each output slot to the corresponding child slot
        for (int i = 0; i < outputs.size() && i < childOutputs.size(); i++) {
            Slot outputSlot = outputs.get(i).toSlot();
            SlotReference childSlot = childOutputs.get(i);
            slotMapping.put(outputSlot, childSlot);
        }

        // Replace slots in the expression using the mapping
        return ExpressionUtils.replace(expression, slotMapping);
    }
}
