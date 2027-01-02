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

package org.apache.doris.qe;

import org.apache.doris.analysis.SetType;
import org.apache.doris.analysis.SetVar;
import org.apache.doris.analysis.SetVar.SetVarType;
import org.apache.doris.analysis.StringLiteral;
import org.apache.doris.analysis.VariableExpr;
import org.apache.doris.catalog.Env;
import org.apache.doris.catalog.Type;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.Config;
import org.apache.doris.common.DdlException;
import org.apache.doris.common.ErrorCode;
import org.apache.doris.common.ErrorReport;
import org.apache.doris.common.PatternMatcher;
import org.apache.doris.common.VariableAnnotation;
import org.apache.doris.common.util.NumericRange;
import org.apache.doris.foundation.util.SerializationUtils;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.persist.GlobalVarPersistInfo;
import org.apache.doris.statistics.StatisticConstants;
import org.apache.doris.statistics.util.StatisticsUtil;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.ImmutableSortedMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.text.similarity.JaroWinklerDistance;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.jetbrains.annotations.NotNull;
import org.json.simple.JSONObject;
import org.json.simple.JSONValue;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.annotation.Nullable;

/**
 * Variable manager, merge session variable and global variable.
 * <p>
 * There are two types of variables, SESSION and GLOBAL.
 * <p>
 * The GLOBAL variable is more like a system configuration, which takes effect globally.
 * The settings for global variables are global and persistent.
 * After the cluster is restarted, the set values ​​can still be restored.
 * The global variables are defined in `GlobalVariable`.
 * The variable of the READ_ONLY attribute cannot be changed,
 * and the variable of the GLOBAL attribute can be changed at runtime.
 * <p>
 * Session variables are session-level, and the scope of these variables is usually
 * in a session connection. The session variables are defined in `SessionVariable`.
 * <p>
 * For the setting of the global variable, the value of the field in the `GlobalVariable` class
 * will be modified directly through the reflection mechanism of Java.
 * <p>
 * For the setting of session variables, there are also two types: Global and Session.
 * <p>
 * 1. Use `set global` comment to set session variables
 * <p>
 * This setting method is equivalent to changing the default value of the session variable.
 * It will modify the `defaultSessionVariable` member.
 * This operation is persistent and global. After the setting is complete, when a new session
 * is established, this default value will be used to generate session-level session variables.
 * This operation will only affect the value of the variable in the newly established session,
 * but will not affect the value of the variable in the current session.
 * <p>
 * 2. Use the `set` comment (no global) to set the session variable
 * <p>
 * This setting method will only change the value of the variable in the current session.
 * After the session ends, this setting will also become invalid.
 */
public class VariableMgr {
    private static final Logger LOG = LogManager.getLogger(VariableMgr.class);

    // Map variable name to variable context which have enough information to change variable value.
    // This map contains info of all session and global variables.
    private static ImmutableMap<String, VarContext> ctxByVarName;
    // Built from ctxByVarName.
    // If a session variable "foo" is an experimental variable,
    // its display name is "experimental_foo"
    private static ImmutableMap<String, VarContext> ctxByDisplayVarName;
    // Visibility and aliases come from immutable annotations; values must still be read on every export.
    private static final ImmutableMap<String, VarContext> SHOWN_CTX_BY_VAR_NAME;

    // This variable is equivalent to the default value of session variables.
    // Whenever a new session is established, the value in this object is copied to the session-level variable.
    private static SessionVariable defaultSessionVariable;

    // The following 4 static fields are for checkpoint.
    // Because ctxByVarName, defaultSessionVariable and the variables in GlobalVariable are static variables,
    // and during the checkpoint process, we cannot modify any values in Serving Catalog, including these static
    // variables. So we use four additional fields provided to the checkpoint thread.
    private static SessionVariable defaultSessionVariableForCkpt;
    private static ImmutableMap<String, VarContext> ctxByVarNameForCkpt;
    // Variable name -> value, for the variables in GlobalVariable that are saved in the image.
    private static Map<String, Object> globalVariablesForCkpt;
    // The names of those that this checkpoint has read, from the last image or from the edit log.
    private static final Set<String> globalVariablesReadForCkpt = Sets.newHashSet();

    // Global read/write lock to protect access of globalSessionVariable.
    private static final ReadWriteLock rwlock = new ReentrantReadWriteLock();
    private static final Lock rlock = rwlock.readLock();
    private static final Lock wlock = rwlock.writeLock();

    // Session variables that have been removed from SessionVariable.java but may still appear in
    // user scripts, JDBC client connection init, or older replayed-edit logs. Looking up these
    // names by SET or SELECT @@ silently no-ops instead of throwing ERR_UNKNOWN_SYSTEM_VARIABLE,
    // so a BE-then-FE rolling upgrade does not break existing workloads. All entries in this set
    // must use lowercase to match the case-insensitive comparison.
    private static final ImmutableSet<String> REMOVED_SESSION_VAR_NAMES = ImmutableSet.of(
            "use_v2_rollup",
            "rewrite_count_distinct_to_bitmap_hll",
            "enable_variant_access_in_original_planner",
            "extract_wide_range_expr",
            "auto_broadcast_join_threshold",
            "runtime_filters_max_num",
            "disable_inverted_index_v1_for_variant",
            "enable_infer_predicate",
            "limit_rows_for_single_instance",
            "nereids_star_schema_support",
            "enable_cbo_statistics",
            "enable_eliminate_sort_node",
            "drop_table_if_ctas_failed",
            "trace_nereids",
            "enable_sync_mv_cost_based_rewrite",
            "enable_vectorized_engine",
            "enable_common_expr_pushdown",
            "enable_common_expr_pushdown_for_inverted_index",
            "enable_phrase_query_sequential_opt",
            "enable_rust_lance_reader",
            "enable_paimon_cpp_reader",
            // Keep old connection-init SET statements valid after removing Hive ACID reads.
            "skip_checking_acid_version_file",
            "enable_nereids_trace",
            "nereids_trace_event_mode",
            "shuffled_agg_node_ids",
            "plan_nereids_dump",
            "enable_variant_schema_auto_cast");

    private static boolean isRemovedSessionVar(String varName) {
        return varName != null && REMOVED_SESSION_VAR_NAMES.contains(varName.toLowerCase());
    }

    // Form map from variable name to its field in Java class.
    static {
        // Session value
        defaultSessionVariable = new SessionVariable();
        ImmutableSortedMap.Builder<String, VarContext> builder = getStringVarContextBuilder(defaultSessionVariable);
        ctxByVarName = builder.build();
        ctxByDisplayVarName = getDisplaySessionVars();
        ImmutableMap.Builder<String, VarContext> shownBuilder = ImmutableMap.builder();
        for (Map.Entry<String, VarContext> entry : ctxByVarName.entrySet()) {
            if (isShown(entry.getValue())) {
                shownBuilder.put(entry);
            }
        }
        SHOWN_CTX_BY_VAR_NAME = shownBuilder.build();
    }

    public static SessionVariable getDefaultSessionVariable() {
        return defaultSessionVariable;
    }

    public static long getDefaultSqlMode() {
        rlock.lock();
        try {
            return defaultSessionVariable.getSqlMode();
        } finally {
            rlock.unlock();
        }
    }

    public static boolean isDynamicPartitionDropProtectionEnabled() {
        rlock.lock();
        try {
            return defaultSessionVariable.isEnableDynamicPartitionDropProtection();
        } finally {
            rlock.unlock();
        }
    }

    /**
     * Sets a persistent global-only session variable while constructing an image.
     *
     * <p>The caller is responsible for persisting the resulting image. This method intentionally does not write an
     * edit log because image construction may happen without a running edit log.</p>
     */
    public static void setGlobalSessionVariableForImage(String name, String value) throws DdlException {
        wlock.lock();
        try {
            VarContext ctx = getVarContext(name);
            Preconditions.checkArgument(ctx != null, "Unknown session variable: %s", name);
            Preconditions.checkArgument(ctx.getObj() == defaultSessionVariable,
                    "Not a session variable: %s", name);
            Preconditions.checkArgument((ctx.getFlag() & VarAttrDef.GLOBAL) != 0,
                    "Session variable is not global-only: %s", name);
            setValue(defaultSessionVariable, new SessionVariableField(ctx.getField()), value);
        } finally {
            wlock.unlock();
        }
    }

    // Set value to a variable
    private static boolean setValue(Object obj, SessionVariableField sessionVariableField, String value)
            throws DdlException {

        Field field = sessionVariableField.getField();
        VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);

        if (VariableVarConverters.hasConverter(attr.name())) {
            value = VariableVarConverters.encode(attr.name(), value).toString();
        }
        return setValueInternal(obj, sessionVariableField, value);
    }

    // The caller has already converted string aliases to their encoded values.
    private static boolean setValueInternal(Object obj, SessionVariableField sessionVariableField, String value)
            throws DdlException {
        Field field = sessionVariableField.getField();
        field.setAccessible(true);
        VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);

        if (!attr.checker().isEmpty() && !attr.checkerOnSetOnly()) {
            Preconditions.checkArgument(obj instanceof SessionVariable);
            try {
                SessionVariable.class.getDeclaredMethod(attr.checker(), String.class).invoke(obj, value);
            } catch (InvocationTargetException e) {
                // Exception thrown from reflect method will always be InvocationTargetException
                ErrorReport.reportDdlException("%s", e.getTargetException().getMessage());
            } catch (Exception e) {
                ErrorReport.reportDdlException(ErrorCode.ERR_INVALID_VALUE, value, attr.name(), e.getMessage());
            }
        }
        value = VarAttrDef.normalizeString(attr.stringCase(), value);
        // If the session variable has specified the setter, then not use reflect
        if (!attr.setter().equals("")) {
            Preconditions.checkArgument(obj instanceof SessionVariable);
            try {
                SessionVariable.class.getDeclaredMethod(attr.setter(), String.class).invoke(obj, value);
            } catch (InvocationTargetException e) {
                ErrorReport.reportDdlException("%s", e.getTargetException().getMessage());
            } catch (Exception e) {
                ErrorReport.reportDdlException(ErrorCode.ERR_INVALID_VALUE, value, attr.name(), e.getMessage());
            }
        } else  {
            try {
                setValue(obj, value, field, attr.name());
            } catch (NumberFormatException e) {
                ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_TYPE_FOR_VAR, attr.name());
            } catch (IllegalAccessException e) {
                ErrorReport.reportDdlException(ErrorCode.ERR_WRONG_VALUE_FOR_VAR, attr.name(), value);
            }
        }

        if (VariableVarCallbacks.hasCallback(attr.name())) {
            VariableVarCallbacks.call(attr.name(), value);
        }

        return true;
    }

    public static void setValue(Object obj, String value, Field field, String name)
            throws IllegalAccessException, DdlException {
        Object parsedValue = parseValue(value, field, name);
        if (obj == null && Env.isCheckpointThread()) {
            // This is a variable in `GlobalVariable`, whose static field belongs to the serving catalog.
            // There is no entry to replace for `version`, which can be set but is not saved in the image.
            globalVariablesForCkpt.replace(name, parsedValue);
            globalVariablesReadForCkpt.add(name);
            return;
        }
        field.set(obj, parsedValue);
    }

    // Parse without publishing the value. Historical callers retain their existing normalization.
    private static Object parseValue(String value, Field field, String name)
            throws IllegalAccessException, DdlException {
        switch (field.getType().getSimpleName()) {
            case "boolean":
                if (value.equalsIgnoreCase("ON") || value.equalsIgnoreCase("TRUE") || value.equals("1")) {
                    return true;
                } else if (value.equalsIgnoreCase("OFF") || value.equalsIgnoreCase("FALSE") || value.equals("0")) {
                    return false;
                }
                throw new IllegalAccessException();
            case "byte":
                return Byte.parseByte(value);
            case "short":
                return Short.parseShort(value);
            case "int":
                return SessionVariable.normalizeIntValue(name, value);
            case "long":
                return SessionVariable.normalizeLongValue(name, Long.parseLong(value));
            case "float":
                return Float.parseFloat(value);
            case "double":
                return Double.parseDouble(value);
            case "String":
                VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
                return attr == null ? value : VarAttrDef.normalizeString(attr.stringCase(), value);
            default:
                throw new DdlException(ErrorCode.ERR_WRONG_TYPE_FOR_VAR.formatErrorMsg(name),
                        ErrorCode.ERR_WRONG_TYPE_FOR_VAR);
        }
    }

    /** Parse encoded input and check its declared bounds without changing a session or global value. */
    public static Object parseAndCheckValue(Field field, String value) throws DdlException {
        VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
        try {
            Object parsed = parseValue(value, field, attr.name());
            if (!attr.minValue().isEmpty() || !attr.maxValue().isEmpty()) {
                // BigDecimal accepts 1e309, but DOUBLE would store infinity even with only a lower bound.
                if ((parsed instanceof Double && !Double.isFinite((Double) parsed))
                        || (parsed instanceof Float && !Float.isFinite((Float) parsed))) {
                    throw new IllegalArgumentException(attr.name() + " must be a finite number, but was " + value);
                }
                // Check the original encoded input, before any spill-size clamping takes effect.
                NumericRange.check(attr.name(), value, attr.minValue(), attr.maxValue());
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new DdlException(ErrorCode.ERR_WRONG_TYPE_FOR_VAR.formatErrorMsg(attr.name()),
                    ErrorCode.ERR_WRONG_TYPE_FOR_VAR);
        } catch (IllegalAccessException e) {
            throw new DdlException(ErrorCode.ERR_WRONG_VALUE_FOR_VAR.formatErrorMsg(attr.name(), value),
                    ErrorCode.ERR_WRONG_VALUE_FOR_VAR);
        } catch (IllegalArgumentException e) {
            throw new DdlException(e.getMessage(), ErrorCode.ERR_WRONG_VALUE_FOR_VAR);
        }
    }

    private static String checkStatementValue(SessionVariable sessionVariable, Field field, String value,
            boolean validatedByMaster) throws DdlException {
        VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
        if (VariableVarConverters.hasConverter(attr.name())) {
            value = VariableVarConverters.encode(attr.name(), value).toString();
        }
        // The successful master result is authoritative; the follower's load timeout bounds can differ.
        if (validatedByMaster) {
            return value;
        }
        if (!attr.minValue().isEmpty() || !attr.maxValue().isEmpty() || attr.checkerOnSetOnly()) {
            try {
                parseAndCheckValue(field, value);
            } catch (DdlException e) {
                ErrorReport.reportDdlException("%s", e.getMysqlErrorCode(), e.getMessage());
            }
        }
        if (attr.checkerOnSetOnly()) {
            try {
                field.getDeclaringClass().getDeclaredMethod(attr.checker(), String.class)
                        .invoke(sessionVariable, value);
            } catch (InvocationTargetException e) {
                ErrorReport.reportDdlException("%s", ErrorCode.ERR_WRONG_VALUE_FOR_VAR,
                        e.getTargetException().getMessage());
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException("Invalid checker for variable " + attr.name(), e);
            }
        }
        return value;
    }

    // revert the operator[set_var] on select/*+ SET_VAR()*/  sql;
    public static void revertSessionValue(SessionVariable obj) throws DdlException {
        Map<SessionVariableField, String> sessionOriginValue = obj.getSessionOriginValue();
        if (!sessionOriginValue.isEmpty()) {
            for (SessionVariableField field : sessionOriginValue.keySet()) {
                // revert session value
                setValue(obj, field, sessionOriginValue.get(field));
            }
        }
    }

    public static SessionVariable newSessionVariable() {
        rlock.lock();
        try {
            return cloneSessionVariable(defaultSessionVariable);
        } finally {
            rlock.unlock();
        }
    }

    public static SessionVariable cloneSessionVariable(SessionVariable var) {
        return SerializationUtils.clone(var);
    }

    // Check if this setVar can be set correctly
    // Do not use ErrorReport.reportDdlException to throw exeception, it will set the query state in connection context.
    // But in some case, we do not want to set the query state and need to ignore that error.
    // Set setVarForNonMasterFE() is an example.
    private static void checkUpdate(SetVar setVar, int flag) throws DdlException {
        if ((flag & VarAttrDef.READ_ONLY) != 0) {
            throw new DdlException(ErrorCode.ERR_VARIABLE_IS_READONLY.formatErrorMsg(setVar.getVariable()));
        }
        if (setVar.getType() == SetType.GLOBAL && (flag & VarAttrDef.SESSION_ONLY) != 0) {
            throw new DdlException(ErrorCode.ERR_LOCAL_VARIABLE.formatErrorMsg(setVar.getVariable()));
        }
        if (setVar.getType() != SetType.GLOBAL && (flag & VarAttrDef.GLOBAL) != 0) {
            throw new DdlException(ErrorCode.ERR_GLOBAL_VARIABLE.formatErrorMsg(setVar.getVariable()));
        }
    }

    // Entry of handling SetVarStmt
    // Input:
    //      sessionVariable: the variable of current session
    //      setVar: variable information that needs to be set
    public static void setVar(SessionVariable sessionVariable, SetVar setVar)
            throws DdlException {
        VarContext varCtx = getVarContext(setVar.getVariable());
        if (varCtx == null) {
            // Silently ignore variables that have been removed from SessionVariable.
            // This preserves backward compatibility for clients still issuing SET on the old name
            // during a BE-then-FE rolling upgrade.
            if (isRemovedSessionVar(setVar.getVariable())) {
                LOG.debug("Ignoring removed session variable: {}", setVar.getVariable());
                return;
            }
            // Check if the variable is in the MySQL compatibility whitelist
            if (isInMySQLCompatWhitelist(setVar.getVariable())) {
                // Silently ignore whitelisted variables for MySQL compatibility
                LOG.debug("Ignoring whitelisted MySQL compatibility variable: {}", setVar.getVariable());
                return;
            }
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_SYSTEM_VARIABLE, setVar.getVariable(),
                    findSimilarSessionVarNames(setVar.getVariable()));
        }
        checkUpdate(setVar, varCtx.getFlag());
        checkAuditVariableValue(varCtx, getValueToSet(setVar, varCtx));
        setVarInternal(sessionVariable, setVar, varCtx);
    }

    // Rejects a value that would break query auditing (QueryAuditPolicy). The check sits on the entries users set
    // variables through, not in setValue: replaying the edit log and loading the image also go through setValue,
    // which would skip a rejected value on one FE only.
    private static void checkAuditVariableValue(VarContext ctx, String value) throws DdlException {
        Optional<String> error = QueryAuditPolicy.checkVariableValue(getName(ctx), value);
        if (error.isPresent()) {
            throw new AuditPolicyException(error.get());
        }
    }

    /** A SET rejected by query audit policy, including one evaluated while building a statement. */
    static class AuditPolicyException extends DdlException {
        AuditPolicyException(String message) {
            super(message);
        }
    }

    public static boolean isAuditPolicyRejection(Throwable error) {
        return ExceptionUtils.indexOfType(error, AuditPolicyException.class) >= 0;
    }

    public static void restoreTemporaryAuditHintValues(SessionVariable session) {
        try {
            revertSessionValue(session);
        } catch (DdlException e) {
            LOG.warn("Failed to restore session values after audit policy rejected parsing", e);
        } finally {
            session.setIsSingleSetVar(false);
            session.clearSessionOriginValue();
        }
    }

    private static String getName(VarContext ctx) {
        return ctx.getField().getAnnotation(VarAttrDef.VarAttr.class).name();
    }

    /**
     * Check if a variable name is in the MySQL compatibility whitelist.
     * This allows MySQL client tools (like phpMyAdmin, mysqldump) to set certain
     * variables that Doris doesn't support without causing errors.
     */
    private static boolean isInMySQLCompatWhitelist(String varName) {
        if (varName == null || Config.mysql_compat_var_whitelist == null) {
            return false;
        }
        String normalizedVarName = varName.toLowerCase();
        for (String whitelistedVar : Config.mysql_compat_var_whitelist) {
            if (whitelistedVar != null && whitelistedVar.toLowerCase().equals(normalizedVarName)) {
                return true;
            }
        }
        return false;
    }

    public static String findSimilarSessionVarNames(String inputName) {
        JaroWinklerDistance jaroWinklerDistance = new JaroWinklerDistance();
        StringJoiner joiner = new StringJoiner(", ", "{", "}");
        ctxByDisplayVarName.keySet().stream()
                .sorted(Comparator.comparingDouble(
                        s -> jaroWinklerDistance.apply(StringUtils.upperCase(s), StringUtils.upperCase(inputName))))
                .limit(3).map(e -> "'" + e + "'").forEach(joiner::add);
        return joiner.toString();
    }

    public static void setVarForNonMasterFE(SessionVariable sessionVariable, SetVar setVar)
            throws DdlException {
        setVarForNonMasterFE(sessionVariable, setVar, false);
    }

    public static void setVarForNonMasterFE(SessionVariable sessionVariable, SetVar setVar,
            boolean validatedByMaster) throws DdlException {
        VarContext varCtx = getVarContext(setVar.getVariable());
        if (varCtx == null) {
            if (isRemovedSessionVar(setVar.getVariable())) {
                LOG.debug("Ignoring removed session variable: {}", setVar.getVariable());
                return;
            }
            // Check if the variable is in the MySQL compatibility whitelist
            if (isInMySQLCompatWhitelist(setVar.getVariable())) {
                // Silently ignore whitelisted variables for MySQL compatibility
                LOG.debug("Ignoring whitelisted MySQL compatibility variable: {}", setVar.getVariable());
                return;
            }
            ErrorReport.reportDdlException(ErrorCode.ERR_UNKNOWN_SYSTEM_VARIABLE, setVar.getVariable());
        }
        // The master validated these settings. Keep the callback's legacy assignment order.
        if (!validatedByMaster) {
            checkAuditVariableValue(varCtx, getValueToSet(setVar, varCtx));
            // Static globals have no session copy. Do not apply an unvalidated value locally.
            if (varCtx.getObj() == null) {
                return;
            }
        }
        setVarInternal(sessionVariable, setVar, varCtx, validatedByMaster);
    }

    /** Apply the master's already-replayed audit GLOBAL assignment to the issuing session if it has a field. */
    public static boolean applyReplayedAuditGlobal(SessionVariable session, String name) throws DdlException {
        VarContext context = getVarContext(name);
        if (context == null) {
            return false;
        }
        String canonicalName = getName(context);
        if (!QueryAuditPolicy.isAlwaysOn() || !QueryAuditPolicy.protectedVariableNames().contains(canonicalName)) {
            return false;
        }
        if ((context.getFlag() & VarAttrDef.GLOBAL) == 0) {
            rlock.lock();
            try {
                Field field = context.getField();
                setValue(session, new SessionVariableField(field), getValue(context.getObj(), field));
            } finally {
                rlock.unlock();
            }
        }
        return true;
    }

    @Nullable
    public static VarContext getVarContext(String name) {
        String varName = name;
        boolean hasExpPrefix = false;
        if (varName.startsWith(VariableAnnotation.EXPERIMENTAL.getPrefix())) {
            varName = varName.substring(VariableAnnotation.EXPERIMENTAL.getPrefix().length());
            hasExpPrefix = true;
        }
        if (varName.startsWith(VariableAnnotation.DEPRECATED.getPrefix())) {
            varName = varName.substring(VariableAnnotation.DEPRECATED.getPrefix().length());
            hasExpPrefix = true;
        }
        VarContext ctx = ctxByVarName.get(varName);
        if (ctx == null) {
            return null;
        }
        // for non-matched prefix, report an error
        VariableAnnotation varType = ctx.getField().getAnnotation(VarAttrDef.VarAttr.class).varType();
        if (hasExpPrefix && (!name.startsWith(varType.getPrefix())
                || varType == VariableAnnotation.NONE)) {
            return null;
        }
        return ctx;
    }

    public static String getCanonicalVarName(String name) {
        VarContext ctx = getVarContext(name);
        if (ctx != null) {
            return ctx.getField().getAnnotation(VarAttrDef.VarAttr.class).name().toLowerCase();
        }
        return name.toLowerCase();
    }

    /**
     * The variable SHOW VARIABLES lists under exactly this name, or null when it lists none: the
     * name is unknown, spelled otherwise (SET takes a name in any case and an experimental
     * variable's name with or without its prefix; SHOW VARIABLES shows one spelling), or the
     * variable is removed or invisible.
     */
    @Nullable
    public static VarContext getShownVarContext(String displayName) {
        VarContext ctx = ctxByDisplayVarName.get(displayName);
        return ctx != null && isShown(ctx) ? ctx : null;
    }

    // Whether SHOW VARIABLES lists the variable: a removed or an invisible one it does not.
    private static boolean isShown(VarContext ctx) {
        return ctx.isShown();
    }

    // The value a SetVar assigns: its literal, or the variable's default for `set variable = DEFAULT`.
    private static String getValueToSet(SetVar setVar, VarContext ctx) throws DdlException {
        // If value is null, this is `set variable = DEFAULT`
        if (setVar.getResult() != null) {
            return setVar.getResult().getStringValue();
        }
        String value = ctx.getDefaultValue();
        if (value == null) {
            ErrorReport.reportDdlException(ErrorCode.ERR_NO_DEFAULT,
                    ctx.getField().getAnnotation(VarAttrDef.VarAttr.class).name());
        }
        return value;
    }

    private static void setVarInternal(SessionVariable sessionVariable, SetVar setVar, VarContext ctx)
            throws DdlException {
        setVarInternal(sessionVariable, setVar, ctx, false);
    }

    private static void setVarInternal(SessionVariable sessionVariable, SetVar setVar, VarContext ctx,
            boolean validatedByMaster) throws DdlException {
        VarAttrDef.VarAttr attr = ctx.getField().getAnnotation(VarAttrDef.VarAttr.class);
        String value = getValueToSet(setVar, ctx);

        // Convert and parse before checking bounds, but reject before changing values or writing the edit log.
        value = checkStatementValue(sessionVariable, ctx.getField(), value, validatedByMaster);

        if (setVar.getType() == SetType.GLOBAL) {
            setGlobalVarAndWriteEditLog(ctx, attr.name(), value);
        }

        // No matter this is a global setting or not, always set session variable.
        Field field = ctx.getField();
        SessionVariableField sessionVariableField = new SessionVariableField(field);
        // if stmt is "Select /*+ SET_VAR(...)*/"
        if (sessionVariable.getIsSingleSetVar()) {
            try {
                sessionVariable.addSessionOriginValue(sessionVariableField, field.get(sessionVariable).toString());
            } catch (Exception e) {
                LOG.warn("failed to collect origin session value ", e);
            }
        }
        setValueInternal(sessionVariable, sessionVariableField, value);
    }

    private static void setGlobalVarAndWriteEditLog(VarContext ctx, String name, String value) throws DdlException {
        // global variable will make effect when is set immediately.
        wlock.lock();
        try {

            setValueInternal(ctx.getObj(), new SessionVariableField(ctx.getField()), value);
            // write edit log
            GlobalVarPersistInfo info = new GlobalVarPersistInfo(defaultSessionVariable, Lists.newArrayList(name));
            Env.getCurrentEnv().getEditLog().logGlobalVariableV2(info);
        } finally {
            wlock.unlock();
        }
    }

    public static void refreshDefaultSessionVariables(String versionMsg, String sessionVar, String value) {
        wlock.lock();
        try {
            VarContext ctx = ctxByVarName.get(sessionVar);
            try {
                setValue(ctx.getObj(), new SessionVariableField(ctx.getField()), value);
            } catch (DdlException e) {
                LOG.warn("failed to set global variable: {}", sessionVar, e);
                return;
            }

            // write edit log
            GlobalVarPersistInfo info = new GlobalVarPersistInfo(defaultSessionVariable,
                    Lists.newArrayList(sessionVar));
            Env.getCurrentEnv().getEditLog().logGlobalVariableV2(info);
        } finally {
            wlock.unlock();
        }
        LOG.info("upgrade FE from {}, set {} to new default value: {}", versionMsg, sessionVar, value);
    }

    /**
     * Rewrites the global values that query_audit_always_on does not allow, such as an enable_audit_plugin=false
     * from the image, to the values they take effect with, so that SHOW VARIABLES shows what the FE enforces. The
     * master runs it when it takes over and writes each rewrite to the edit log as SET GLOBAL does, so the followers
     * show the same values.
     */
    public static void applyQueryAuditPolicyToGlobalValues() throws DdlException {
        if (!QueryAuditPolicy.isAlwaysOn()) {
            return;
        }
        wlock.lock();
        try {
            for (String name : QueryAuditPolicy.protectedVariableNames()) {
                VarContext ctx = ctxByVarName.get(name);
                String value = getValue(ctx.getObj(), ctx.getField());
                String effectiveValue = QueryAuditPolicy.effectiveVariableValue(name, value);
                if (effectiveValue.equals(value)) {
                    continue;
                }
                setGlobalVarAndWriteEditLog(ctx, name, effectiveValue);
                LOG.info("{} is enabled, set global variable {} from {} to {}",
                        QueryAuditPolicy.QUERY_AUDIT_ALWAYS_ON, name, value, effectiveValue);
            }
        } finally {
            wlock.unlock();
        }
    }

    public static void setLowerCaseTableNames(int mode) throws DdlException {
        VarContext ctx = ctxByVarName.get(GlobalVariable.LOWER_CASE_TABLE_NAMES);
        setGlobalVarAndWriteEditLog(ctx, GlobalVariable.LOWER_CASE_TABLE_NAMES, "" + mode);
    }

    // global variable persistence
    public static void write(DataOutputStream out) throws IOException {
        if (Env.isCheckpointThread()) {
            // If this is checkpoint thread, we should write values in `defaultSessionVariableForCkpt` and
            // `globalVariablesForCkpt` to the image instead of `defaultSessionVariable` and `GlobalVariable`.
            defaultSessionVariableForCkpt.write(out);
            new GlobalVarPersistInfo(globalVariablesForCkpt).write(out);
            return;
        }
        defaultSessionVariable.write(out);
        // get all global variables
        List<String> varNames = GlobalVariable.getPersistentGlobalVarNames();
        GlobalVarPersistInfo info = new GlobalVarPersistInfo(defaultSessionVariable, varNames);
        info.write(out);
    }

    public static void read(DataInputStream in) throws IOException, DdlException {
        wlock.lock();
        try {
            SessionVariable variablesToRead = defaultSessionVariable;
            if (Env.isCheckpointThread()) {
                // If this is checkpoint thread, we should read value to set them to `defaultSessionVariableForCkpt`
                // instead of `defaultSessionVariable`.
                // This approach ensures that checkpoint threads do not modify the values in serving catalog.
                variablesToRead = defaultSessionVariableForCkpt;
            }
            variablesToRead.readFields(in);
            GlobalVarPersistInfo info = GlobalVarPersistInfo.read(in);
            replayGlobalVariableV2(info, true);
        } finally {
            wlock.unlock();
        }
    }

    // this method is used to replace the `replayGlobalVariable()`
    public static void replayGlobalVariableV2(GlobalVarPersistInfo info, boolean fromImage) throws DdlException {
        wlock.lock();
        try {
            String json = info.getPersistJsonString();
            JSONObject root = (JSONObject) JSONValue.parse(json);
            // if not variable version, we set it to 0 to ensure we could force set global variable.
            boolean hasVariableVersion = root.containsKey(GlobalVariable.VARIABLE_VERSION);
            if (fromImage && !hasVariableVersion) {
                root.put(GlobalVariable.VARIABLE_VERSION, GlobalVariable.VARIABLE_VERSION_0);
            }
            for (Object varName : root.keySet()) {
                VarContext varContext = ctxByVarName.get((String) varName);
                if (Env.isCheckpointThread()) {
                    // If this is checkpoint thread, we should write value in `ctxByVarNameForCkpt` to the image
                    // instead of `ctxByVarName`.
                    varContext = ctxByVarNameForCkpt.get((String) varName);
                }
                if (varContext == null) {
                    LOG.error("failed to get global variable {} when replaying", (String) varName);
                    continue;
                }
                try {
                    setValue(varContext.getObj(), new SessionVariableField(varContext.getField()),
                            root.get(varName).toString());
                } catch (Exception exception) {
                    LOG.warn("Exception during replay global variabl {} oplog, {}, THIS EXCEPTION WILL BE IGNORED.",
                            (String) varName, exception.getMessage());
                }
            }
        } finally {
            wlock.unlock();
        }
    }

    // Get variable value through variable name, used to satisfy statement like `SELECT @@comment_version`
    public static void fillValue(SessionVariable var, VariableExpr desc) throws AnalysisException {
        VarContext ctx = getVarContext(desc.getName());
        if (ctx == null) {
            if (isRemovedSessionVar(desc.getName())) {
                // Treat removed session variables as empty string for read access,
                // preserving compatibility with clients that still SELECT @@<removed_var>.
                desc.setType(Type.VARCHAR);
                desc.setStringValue("");
                return;
            }
            ErrorReport.reportAnalysisException(ErrorCode.ERR_UNKNOWN_SYSTEM_VARIABLE, desc.getName());
        }

        if (desc.getSetType() == SetType.GLOBAL) {
            rlock.lock();
            try {
                fillValue(ctx.getObj(), ctx.getField(), desc);
            } finally {
                rlock.unlock();
            }
        } else {
            fillValue(var, ctx.getField(), desc);
        }
    }

    private static void fillValue(Object obj, Field field, VariableExpr desc) {
        VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
        if (!Strings.isNullOrEmpty(attr.convertBoolToLongMethod())) {
            try {
                Preconditions.checkArgument(obj instanceof SessionVariable);
                long val = (Long) SessionVariable.class.getDeclaredMethod(attr.convertBoolToLongMethod(), Boolean.class)
                        .invoke(obj, field.getBoolean(obj));
                desc.setType(Type.BIGINT);
                desc.setIntValue(val);
            } catch (Exception e) {
                // should not happen
                LOG.warn("failed to convert bool to long for var: {}", field.getName(), e);
            }
        } else {
            try {
                switch (field.getType().getSimpleName()) {
                    case "boolean":
                        desc.setType(Type.BOOLEAN);
                        desc.setBoolValue(field.getBoolean(obj));
                        break;
                    case "byte":
                        desc.setType(Type.TINYINT);
                        desc.setIntValue(field.getByte(obj));
                        break;
                    case "short":
                        desc.setType(Type.SMALLINT);
                        desc.setIntValue(field.getShort(obj));
                        break;
                    case "int":
                        desc.setType(Type.INT);
                        desc.setIntValue(field.getInt(obj));
                        break;
                    case "long":
                        desc.setType(Type.BIGINT);
                        desc.setIntValue(field.getLong(obj));
                        break;
                    case "float":
                        desc.setType(Type.FLOAT);
                        desc.setFloatValue(field.getFloat(obj));
                        break;
                    case "double":
                        desc.setType(Type.DOUBLE);
                        desc.setFloatValue(field.getDouble(obj));
                        break;
                    case "String":
                        desc.setType(Type.VARCHAR);
                        desc.setStringValue((String) field.get(obj));
                        break;
                    default:
                        desc.setType(Type.VARCHAR);
                        desc.setStringValue("");
                        break;
                }
            } catch (IllegalAccessException e) {
                LOG.warn("Access failed.", e);
            }
        }
    }

    private static String getValue(SessionVariable var, String name, SetType setType) throws AnalysisException {
        VarContext ctx = ctxByVarName.get(name);
        if (ctx == null) {
            if (isRemovedSessionVar(name)) {
                return "";
            }
            ErrorReport.reportAnalysisException(ErrorCode.ERR_UNKNOWN_SYSTEM_VARIABLE, name);
        }

        if (setType == SetType.GLOBAL) {
            rlock.lock();
            try {
                return getValue(ctx.getObj(), ctx.getField());
            } finally {
                rlock.unlock();
            }
        } else {
            return getValue(var, ctx.getField());
        }
    }

    // Get variable value through variable name, used to satisfy statement like `SELECT @@comment_version`
    // For test only
    public static String getValue(SessionVariable var, VariableExpr desc) throws AnalysisException {
        return getValue(var, desc.getName(), desc.getSetType());
    }

    // For Nereids optimizer
    public static @Nullable Literal getLiteral(SessionVariable var, String name, SetType setType) {
        if (isRemovedSessionVar(name)) {
            // Match the no-op behavior used by setVar/getValue for removed session
            // variables so that SELECT @@<removed_var> doesn't break clients during
            // a BE-then-FE rolling upgrade.
            return new org.apache.doris.nereids.trees.expressions.literal.StringLiteral("");
        }
        VarContext ctx = getVarContext(name);
        if (ctx == null) {
            return null;
        }

        if (setType == SetType.GLOBAL) {
            rlock.lock();
            try {
                return getLiteral(ctx.getObj(), ctx.getField());
            } finally {
                rlock.unlock();
            }
        } else {
            return getLiteral(var, ctx.getField());
        }
    }

    private static Literal getLiteral(Object obj, Field field) {
        VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
        if (!Strings.isNullOrEmpty(attr.convertBoolToLongMethod())) {
            try {
                Preconditions.checkArgument(obj instanceof SessionVariable);
                long val = (Long) SessionVariable.class.getDeclaredMethod(attr.convertBoolToLongMethod(), Boolean.class)
                        .invoke(obj, field.getBoolean(obj));
                return Literal.of(Long.valueOf(val));
            } catch (Exception e) {
                // should not happen
                LOG.warn("failed to convert bool to long for var: {}", field.getName(), e);
            }
        }
        try {
            switch (field.getType().getSimpleName()) {
                case "boolean":
                    return Literal.of(field.getBoolean(obj));
                case "byte":
                    return Literal.of(field.getByte(obj));
                case "short":
                    return Literal.of(field.getShort(obj));
                case "int":
                    return Literal.of(field.getInt(obj));
                case "long":
                    return Literal.of(field.getLong(obj));
                case "float":
                    return Literal.of(field.getFloat(obj));
                case "double":
                    return Literal.of(field.getDouble(obj));
                case "String":
                    return Literal.of((String) field.get(obj));
                default:
                    return Literal.of("");
            }
        } catch (IllegalAccessException e) {
            LOG.warn("Access failed.", e);
        }
        return Literal.of("");
    }

    private static String getValue(Object obj, Field field) {
        try {
            switch (field.getType().getSimpleName()) {
                case "boolean":
                    return Boolean.toString(field.getBoolean(obj));
                case "byte":
                    return Byte.toString(field.getByte(obj));
                case "short":
                    return Short.toString(field.getShort(obj));
                case "int":
                    return Integer.toString(field.getInt(obj));
                case "long":
                    return Long.toString(field.getLong(obj));
                case "float":
                    return Float.toString(field.getFloat(obj));
                case "double":
                    return Double.toString(field.getDouble(obj));
                case "String":
                    return (String) field.get(obj);
                default:
                    return "";
            }
        } catch (IllegalAccessException e) {
            LOG.warn("Access failed.", e);
        }
        return "";
    }

    /**
     * return the VarContext map with display var name.
     * For example, if a session variable "foo" is an experimental variable,
     * its display name is "experimental_foo"
     *
     * @return
     */
    private static ImmutableMap<String, VarContext> getDisplaySessionVars() {
        Map<String, VarContext> result = Maps.newHashMap();
        for (Map.Entry<String, VarContext> entry : ctxByVarName.entrySet()) {
            VarContext varContext = entry.getValue();
            VarAttrDef.VarAttr varAttr = varContext.getField().getAnnotation(VarAttrDef.VarAttr.class);
            result.put(varAttr.varType().getPrefix() + entry.getKey(), varContext);
        }
        return ImmutableMap.copyOf(result);
    }

    public static void setAllVarsToDefaultValue(SessionVariable sessionVariable, SetType setType)
            throws DdlException {
        for (Map.Entry<String, VarContext> entry : ctxByDisplayVarName.entrySet()) {
            VarContext varCtx = entry.getValue();
            String defaultValue = varCtx.defaultValue;
            String currentValue = getValue(sessionVariable, varCtx.getField());

            // Skip if current value is already the default value
            if (defaultValue.equals(currentValue)) {
                continue;
            }

            SetVar setVar = new SetVar(setType, entry.getKey(),
                    new StringLiteral(defaultValue), SetVarType.SET_SESSION_VAR);
            try {
                checkUpdate(setVar, varCtx.getFlag());
            } catch (DdlException e) {
                LOG.debug("no need to set var for non master fe: {}", setVar.getVariable(), e);
                continue;
            }
            // A default that query_audit_always_on does not allow, such as enable_prepared_stmt_audit_log=false,
            // leaves its variable as it is instead of failing the whole UNSET ALL.
            Optional<String> auditError = QueryAuditPolicy.checkVariableValue(getName(varCtx), defaultValue);
            if (auditError.isPresent()) {
                LOG.debug("skip resetting variable {}: {}", setVar.getVariable(), auditError.get());
                continue;
            }
            setVarInternal(sessionVariable, setVar, varCtx);
        }
    }

    public static String getDefaultValue(String key) {
        VarContext varContext = ctxByDisplayVarName.get(key);
        return varContext == null ? null : varContext.defaultValue;
    }

    // Dump all fields. Used for `show variables`
    public static List<List<String>> dump(SetType type, SessionVariable sessionVar, PatternMatcher matcher) {
        List<List<String>> changedRows = Lists.newArrayList();
        List<List<String>> defaultRows = Lists.newArrayList();
        // Hold the read lock when session dump, because this option need to access global variable.
        rlock.lock();
        try {
            for (Map.Entry<String, VarContext> entry : ctxByDisplayVarName.entrySet()) {
                if (!isShown(entry.getValue())) {
                    continue;
                }
                // Filter variable not match to the regex.
                if (matcher != null && !matcher.match(entry.getKey())) {
                    continue;
                }
                VarContext ctx = entry.getValue();

                List<String> row = Lists.newArrayList();

                row.add(entry.getKey());
                if (type != SetType.GLOBAL && ctx.getObj() == defaultSessionVariable) {
                    // In this condition, we may retrieve session variables for caller.
                    row.add(getValue(sessionVar, ctx.getField()));
                } else {
                    row.add(getValue(ctx.getObj(), ctx.getField()));
                }

                if (row.size() > 1 && VariableVarConverters.hasConverter(row.get(0))) {
                    try {
                        row.set(1, VariableVarConverters.decode(row.get(0), Long.valueOf(row.get(1))));
                    } catch (DdlException e) {
                        row.set(1, "");
                        LOG.warn("Decode session variable failed");
                    }
                }

                VarContext varContext = ctxByDisplayVarName.get(entry.getKey());
                if (VariableVarConverters.hasConverter(row.get(0))) {
                    try {
                        row.add(VariableVarConverters.decode(row.get(0), Long.valueOf(varContext.defaultValue)));
                    } catch (DdlException e) {
                        row.add(varContext.defaultValue);
                        LOG.warn(String.format("encode session variable %s failed", row.get(0)));
                    }
                } else {
                    row.add(varContext.defaultValue);
                }
                if (row.get(1).equals(row.get(2))) {
                    row.add("0");
                    defaultRows.add(row);
                } else {
                    row.add("1");
                    changedRows.add(row);
                }
            }
        } finally {
            rlock.unlock();
        }

        // Sort all variables by variable name.
        Collections.sort(changedRows, new Comparator<List<String>>() {
            @Override
            public int compare(List<String> o1, List<String> o2) {
                return o1.get(0).compareTo(o2.get(0));
            }
        });

        Collections.sort(defaultRows, new Comparator<List<String>>() {
            @Override
            public int compare(List<String> o1, List<String> o2) {
                return o1.get(0).compareTo(o2.get(0));
            }
        });

        changedRows.addAll(defaultRows);
        return changedRows;
    }

    public static List<List<String>> dumpChangedVars(SessionVariable sessionVar) {
        // Hold the read lock when session dump, because this option need to access global variable.
        rlock.lock();
        List<List<String>> changedRows = Lists.newArrayList();
        try {
            for (Map.Entry<String, VarContext> entry : ctxByDisplayVarName.entrySet()) {
                VarContext ctx = entry.getValue();
                if (!isShown(ctx)) {
                    continue;
                }
                List<String> row = Lists.newArrayList();
                String varName = entry.getKey();
                String curValue = getValue(sessionVar, ctx.getField());
                String defaultValue = ctx.getDefaultValue();
                if (VariableVarConverters.hasConverter(varName)) {
                    try {
                        defaultValue = VariableVarConverters.decode(varName, Long.valueOf(defaultValue));
                        curValue = VariableVarConverters.decode(varName, Long.valueOf(curValue));
                    } catch (DdlException e) {
                        LOG.warn("Decode session variable {} failed, reason: {}", varName, e.getMessage());
                    }
                }

                if (curValue.equals(defaultValue)) {
                    continue;
                }

                row.add(varName);
                row.add(curValue);
                row.add(defaultValue);
                changedRows.add(row);
            }
        } finally {
            rlock.unlock();
        }

        return changedRows;
    }

    /**
     * Returns all visible session variables for the given {@link SessionVariable} as a flat
     * {@code Map<String, String>}. Invisible and removed variables are excluded.
     *
     * <p>This is used by the connector SPI to pass the full session state to plugins
     * without a hard-coded whitelist.</p>
     */
    public static Map<String, String> toMap(SessionVariable sessionVar) {
        Map<String, String> result = Maps.newHashMapWithExpectedSize(SHOWN_CTX_BY_VAR_NAME.size());
        rlock.lock();
        try {
            for (Map.Entry<String, VarContext> entry : SHOWN_CTX_BY_VAR_NAME.entrySet()) {
                VarContext ctx = entry.getValue();
                result.put(entry.getKey(), getValue(sessionVar, ctx.getField()));
            }
        } finally {
            rlock.unlock();
        }
        return result;
    }

    public static class VarContext {
        private Field field;
        private Object obj;
        private int flag;
        private String defaultValue;
        // Read once from the field's annotation: every dump of the session variables (the audit log of
        // each query, each connector session) asks for every variable.
        private final boolean shown;

        public VarContext(Field field, Object obj, int flag, String defaultValue) {
            VarAttrDef.VarAttr varAttr = field.getAnnotation(VarAttrDef.VarAttr.class);
            this.shown = varAttr != null && !VariableAnnotation.REMOVED.equals(varAttr.varType())
                    && (VarAttrDef.INVISIBLE & varAttr.flag()) == 0;
            this.field = field;
            this.obj = obj;
            this.flag = flag;
            this.defaultValue = defaultValue;
        }

        public Field getField() {
            return field;
        }

        public Object getObj() {
            return obj;
        }

        public int getFlag() {
            return flag;
        }

        public String getDefaultValue() {
            return defaultValue;
        }

        public boolean isShown() {
            return shown;
        }
    }

    public static void createDefaultSessionVariableForCkpt() {
        defaultSessionVariableForCkpt = new SessionVariable();
        ImmutableSortedMap.Builder<String, VarContext> builder
                = getStringVarContextBuilder(defaultSessionVariableForCkpt);
        ctxByVarNameForCkpt = builder.build();
        // Like a new SessionVariable, start with the default values. The static fields may have been set since.
        globalVariablesForCkpt = Maps.newHashMap();
        for (String name : GlobalVariable.getPersistentGlobalVarNames()) {
            VarContext varContext = ctxByVarName.get(name);
            try {
                globalVariablesForCkpt.put(name,
                        parseValue(varContext.getDefaultValue(), varContext.getField(), name));
            } catch (IllegalAccessException | DdlException e) {
                throw new IllegalStateException("invalid default value of global variable " + name, e);
            }
        }
    }

    public static void destroyDefaultSessionVariableForCkpt() {
        defaultSessionVariableForCkpt = null;
        ctxByVarNameForCkpt = null;
        globalVariablesForCkpt = null;
        globalVariablesReadForCkpt.clear();
    }

    public static boolean isNewTypeCoercionEnabled() {
        return valueForThisThread(GlobalVariable.ENABLE_NEW_TYPE_COERCION_BEHAVIOR,
                GlobalVariable.enableNewTypeCoercionBehavior);
    }

    // A checkpoint analyzes stored statements again. They need the value at that place of the image or the log.
    // As long as the checkpoint has read none, take the live one.
    private static boolean valueForThisThread(String name, boolean liveValue) {
        return Env.isCheckpointThread() && globalVariablesReadForCkpt.contains(name)
                ? (boolean) globalVariablesForCkpt.get(name) : liveValue;
    }

    @NotNull
    private static ImmutableSortedMap.Builder<String, VarContext> getStringVarContextBuilder(
            SessionVariable sessionVariable) {
        ImmutableSortedMap.Builder<String, VarContext> builder =
                ImmutableSortedMap.orderedBy(String.CASE_INSENSITIVE_ORDER);
        for (Field field : SessionVariable.class.getDeclaredFields()) {
            VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
            if (attr == null) {
                continue;
            }

            field.setAccessible(true);
            VarContext varContext = new VarContext(field, sessionVariable, VarAttrDef.SESSION | attr.flag(),
                    getValue(sessionVariable, field));

            // 1. Register the primary name.
            builder.put(attr.name(), varContext);

            // 2. Register all aliases, pointing to the SAME VarContext.
            for (String aliasName : attr.alias()) {
                builder.put(aliasName, varContext);
            }
        }

        // Variables only exist in global environment.
        for (Field field : GlobalVariable.class.getDeclaredFields()) {
            VarAttrDef.VarAttr attr = field.getAnnotation(VarAttrDef.VarAttr.class);
            if (attr == null) {
                continue;
            }

            field.setAccessible(true);
            builder.put(attr.name(),
                    new VarContext(field, null, VarAttrDef.GLOBAL | attr.flag(), getValue(null, field)));
        }
        return builder;
    }

    public static void forceUpdateVariables() {
        int currentVariableVersion = GlobalVariable.variableVersion;
        String updateInfo = currentVariableVersion + "to" + GlobalVariable.CURRENT_VARIABLE_VERSION;
        if (currentVariableVersion == GlobalVariable.VARIABLE_VERSION_0) {
            // update from 2.0.15 or below to 2.0.16 or higher
            if (VariableMgr.newSessionVariable().nereidsTimeoutSecond == 5) {
                VariableMgr.refreshDefaultSessionVariables(updateInfo,
                        SessionVariable.NEREIDS_TIMEOUT_SECOND, "30");
            }
        }
        if (currentVariableVersion < GlobalVariable.VARIABLE_VERSION_100) {
            // update from 2.1.6 or below to 2.1.7 or higher
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_NEREIDS_DML,
                    String.valueOf(true));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_NEREIDS_DML_WITH_PIPELINE,
                    String.valueOf(true));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_NEREIDS_PLANNER,
                    String.valueOf(true));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_FALLBACK_TO_ORIGINAL_PLANNER,
                    String.valueOf(true));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_PIPELINE_X_ENGINE,
                    String.valueOf(true));
        }
        if (currentVariableVersion < GlobalVariable.VARIABLE_VERSION_101) {
            if (StatisticsUtil.getAutoAnalyzeTableWidthThreshold()
                    < StatisticConstants.AUTO_ANALYZE_TABLE_WIDTH_THRESHOLD) {
                VariableMgr.refreshDefaultSessionVariables(updateInfo,
                        SessionVariable.AUTO_ANALYZE_TABLE_WIDTH_THRESHOLD,
                        String.valueOf(StatisticConstants.AUTO_ANALYZE_TABLE_WIDTH_THRESHOLD));
            }
            if (StatisticsUtil.getTableStatsHealthThreshold()
                    < StatisticConstants.TABLE_STATS_HEALTH_THRESHOLD) {
                VariableMgr.refreshDefaultSessionVariables(updateInfo,
                        SessionVariable.TABLE_STATS_HEALTH_THRESHOLD,
                        String.valueOf(StatisticConstants.TABLE_STATS_HEALTH_THRESHOLD));
            }
        }
        if (currentVariableVersion < GlobalVariable.VARIABLE_VERSION_200) {
            // update from 3.0.2 or below to 3.0.3 or higher
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_FALLBACK_TO_ORIGINAL_PLANNER,
                    String.valueOf(false));
        }
        if (currentVariableVersion < GlobalVariable.VARIABLE_VERSION_300) {
            // update from 3.0.x to 3.1.0 or higher
            long sqlMode = defaultSessionVariable.sqlMode;
            // remove mode_default flag
            if ((sqlMode & SqlModeHelper.MODE_DEFAULT) != 0) {
                sqlMode ^= SqlModeHelper.MODE_DEFAULT;
            }
            // add ONLY_FULL_GROUP_BY to sql_mode to let behavior not change
            sqlMode |= SqlModeHelper.MODE_ONLY_FULL_GROUP_BY;
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.SQL_MODE,
                    String.valueOf(sqlMode));
        }
        if (currentVariableVersion < GlobalVariable.VARIABLE_VERSION_400) {
            // update to 4.0.0
            // update from older version, use legacy behavior.
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    GlobalVariable.ENABLE_ANSI_QUERY_ORGANIZATION_BEHAVIOR,
                    String.valueOf(false));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    GlobalVariable.ENABLE_NEW_TYPE_COERCION_BEHAVIOR,
                    String.valueOf(false));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_SQL_CACHE,
                    String.valueOf(true));
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.ENABLE_NEREIDS_DISTRIBUTE_PLANNER,
                    String.valueOf(true));
        }
        if (currentVariableVersion < GlobalVariable.VARIABLE_VERSION_401) {
            // Persisted session defaults retain the old absolute probe count and zero ratio on upgrade.
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    SessionVariable.IVF_NPROBE, String.valueOf(-1));
            if (defaultSessionVariable.ivfNprobeRatio == 0.0) {
                VariableMgr.refreshDefaultSessionVariables(updateInfo,
                        SessionVariable.IVF_NPROBE_RATIO, String.valueOf(0.05));
            }
        }
        if (currentVariableVersion < GlobalVariable.CURRENT_VARIABLE_VERSION) {
            VariableMgr.refreshDefaultSessionVariables(updateInfo,
                    GlobalVariable.VARIABLE_VERSION,
                    String.valueOf(GlobalVariable.CURRENT_VARIABLE_VERSION));
        }
    }
}
