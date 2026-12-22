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

package org.apache.doris.nereids.trees.expressions.functions.ai;

import org.apache.doris.catalog.AIResource;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.FunctionSignature;
import org.apache.doris.catalog.Resource;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.mysql.privilege.PrivPredicate;
import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.ExplicitlyCastableSignature;
import org.apache.doris.nereids.trees.expressions.functions.PropagateNullable;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunction;
import org.apache.doris.nereids.trees.expressions.functions.scalar.ScalarFunctionParams;
import org.apache.doris.nereids.trees.expressions.literal.JsonLiteral;
import org.apache.doris.nereids.trees.expressions.literal.NullLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.expressions.literal.StringLiteral;
import org.apache.doris.nereids.trees.expressions.visitor.ExpressionVisitor;
import org.apache.doris.nereids.types.DataType;
import org.apache.doris.nereids.types.JsonType;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;

import java.util.List;

/**
 * Base class for AI related functions.
 */
public abstract class AIFunction extends ScalarFunction
        implements PropagateNullable, ExplicitlyCastableSignature {
    /**
     * constructor with at least 1 argument.
     */
    public AIFunction(String name, Expression... expressions) {
        super(name, expressions);
        if (children.isEmpty()) {
            throw new AnalysisException(name + " requires at least 1 argument.");
        }
    }

    protected AIFunction(ScalarFunctionParams functionParams) {
        super(functionParams);
    }

    public abstract int getCoreArgsNum();

    /** Constructors insert the default resource before this check, so argument zero is always the resource. */
    public boolean hasOption() {
        return arity() == getCoreArgsNum() + 2;
    }

    public Expression getOptionArgument() {
        return getArgument(arity() - 1);
    }

    /** Add a trailing JSON option to each base signature and retain both forms. */
    public static List<FunctionSignature> appendOptionSignatures(List<FunctionSignature> baseSignatures) {
        ImmutableList.Builder<FunctionSignature> signatures = ImmutableList.builder();
        signatures.addAll(baseSignatures);
        for (FunctionSignature base : baseSignatures) {
            signatures.add(base.withArgumentTypes(false, ImmutableList.<DataType>builder()
                    .addAll(base.argumentsTypes).add(JsonType.INSTANCE).build()));
        }
        return signatures.build();
    }

    /** Prefer a declared JSON input such as embed(resource, file) over an implicit resource. */
    public static Expression[] prependDefaultResourceForJsonOption(
            List<FunctionSignature> signatures, Expression... args) {
        int last = args.length - 1;
        if (!args[last].getDataType().isJsonType() || signatures.stream()
                .anyMatch(s -> s.arity == args.length && s.getArgType(last).isJsonType())) {
            return args;
        }
        Expression[] result = new Expression[args.length + 1];
        result[0] = new StringLiteral(getResourceName());
        System.arraycopy(args, 0, result, 1, args.length);
        return result;
    }

    protected static Expression[] resolveArrayArguments(Expression arg0, Expression arg1, Expression arg2) {
        DataType second = arg1.getDataType();
        DataType last = arg2.getDataType();
        return second.isArrayType() || (second.isNullType() && (last.isJsonType() || last.isStringLikeType()))
                ? new Expression[] {new StringLiteral(getResourceName()), arg0, arg1, arg2}
                : new Expression[] {arg0, arg1, arg2};
    }

    @Override
    public boolean isDeterministic() {
        return false;
    }

    @Override
    public void checkLegalityAfterRewrite() {
        checkArguments(true);
    }

    private void checkArguments(boolean afterRewrite) {
        if (hasOption()) {
            checkOption(getName(), getOptionArgument(), afterRewrite);
        }
        if (arity() >= getCoreArgsNum() + 1) {
            AIResource resource = checkResourceArgument(getName(), getArgument(0));
            if (resource != null) {
                validateAIResource(resource);
                Resource.registerUsedAIResourceName(resource.getName());
            }
        }
    }

    /** Check constancy before coercion and validate folded JSON objects after rewriting. */
    public static void checkOption(String functionName, Expression option, boolean afterRewrite) {
        if (!option.isConstant()) {
            throw new AnalysisException(functionName + " option must be constant");
        }
        if (!afterRewrite || !(option instanceof JsonLiteral)) {
            return;
        }
        // JsonLiteral stores the compact serialization of an already parsed JSON value.
        if (!((JsonLiteral) option).getStringValue().startsWith("{")) {
            throw new AnalysisException(functionName + " option must be a JSON object");
        }
    }

    /** Resolve a constant resource name and check the caller's usage privilege. */
    public static AIResource checkResourceArgument(String functionName, Expression arg) {
        Expression value = ExpressionUtils.foldConstantArgument(arg);
        if (value instanceof NullLiteral) {
            return null;
        }
        if (!value.isLiteral()) {
            String label = functionName.equals("ai_agg") ? "AI_AGG" : "AI Function";
            throw new AnalysisException(label + " must accept literal for the resource name.");
        }
        if (!(value instanceof StringLikeLiteral)) {
            throw new AnalysisException(functionName + " resource name must be a STRING literal");
        }
        String resourceName = ((StringLikeLiteral) value).getStringValue();
        checkResourceUsagePrivilege(resourceName);
        Resource resource = Env.getCurrentEnv().getResourceMgr().getResource(resourceName);
        if (!(resource instanceof AIResource)) {
            throw new AnalysisException("AI resource '" + resourceName + "' does not exist");
        }
        return (AIResource) resource;
    }

    protected void validateAIResource(AIResource aiResource) {
        validateGeneralProperties(aiResource);
    }

    public static void validateGeneralProperties(AIResource aiResource) {
        if (!aiResource.hasCompleteGeneralProperties()) {
            throw new AnalysisException("AI resource '" + aiResource.getName()
                    + "' does not contain complete general AI properties");
        }
    }

    public static void checkResourceUsagePrivilege(String resourceName) {
        if (!Env.getCurrentEnv().getAccessManager()
                .checkResourcePriv(ConnectContext.get(), resourceName, PrivPredicate.USAGE)) {
            throw new AnalysisException(ErrorCode.ERR_RESOURCE_ACCESS_DENIED_ERROR.formatErrorMsg(
                    PrivPredicate.USAGE.getPrivs().toString(), resourceName));
        }
    }

    /**
     *  If a user doesn't specify which resource to use when calling a function
     *  the current session variable will automatically allocate a resource.
     *  <p>
     *  1. First, attempt to use the user-specified argument passed to the function.
     *  2. If not available, try using the global default AI resource.
     */
    public static String getResourceName() throws AnalysisException {
        String resourceName = ConnectContext.get().getSessionVariable().defaultAIResource;
        if (Strings.isNullOrEmpty(resourceName)) {
            throw new AnalysisException("Please specify the AI Resource in argument "
                    + "or session variable.");
        }
        return resourceName;
    }

    @Override
    public void checkLegalityBeforeTypeCoercion() {
        checkArguments(false);
    }

    @Override
    public abstract <R, C> R accept(ExpressionVisitor<R, C> visitor, C context);
}
