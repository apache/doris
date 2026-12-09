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

package org.apache.doris.nereids;

import org.apache.doris.nereids.exceptions.AnalysisException;
import org.apache.doris.nereids.trees.expressions.CTEId;
import org.apache.doris.nereids.trees.expressions.Slot;
import org.apache.doris.nereids.trees.plans.Plan;
import org.apache.doris.nereids.trees.plans.logical.LogicalPlan;
import org.apache.doris.nereids.trees.plans.logical.LogicalSubQueryAlias;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.qe.GlobalVariable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import javax.annotation.Nullable;

/**
 * Context used for CTE analysis and register
 */
public class CTEContext {

    private final CTEId cteId;
    private final String name;
    private List<Slot> recursiveCteOutputs;
    // this cache only use once
    private LogicalPlan analyzedPlan;

    private final Map<String, CTEContext> cteContextMap;
    private final CTEContext previousCteContext;
    private Map<CTEId, CTEContext> cteContextsById;

    /* build head CTEContext */
    public CTEContext() {
        this(CTEId.DEFAULT, null, (CTEContext) null);
    }

    /**
     * CTEContext
     */
    public CTEContext(CTEId cteId, @Nullable LogicalSubQueryAlias<Plan> parsedPlan,
            @Nullable CTEContext previousCteContext) {
        if ((parsedPlan == null && previousCteContext != null) || (parsedPlan != null && previousCteContext == null)) {
            throw new AnalysisException("Only first CteContext can contains null cte plan or previousCteContext");
        }
        this.name = parsedPlan == null ? null : currentLowerCaseTableNames() != 0
                ? parsedPlan.getAlias().toLowerCase(Locale.ROOT) : parsedPlan.getAlias();
        this.cteContextMap = previousCteContext == null
                ? ImmutableMap.of()
                : ImmutableMap.<String, CTEContext>builder()
                        .putAll(previousCteContext.cteContextMap)
                        .put(name, this)
                        // if inner name same with outer name, use inner name in this scope.
                        .buildKeepingLast();
        this.cteId = cteId;
        this.previousCteContext = previousCteContext;
        this.recursiveCteOutputs = ImmutableList.of();
    }

    /**
     * CTEContext for recursive cte
     */
    public CTEContext(CTEId cteId, String cteName, List<Slot> recursiveCteOutputs) {
        this.cteId = cteId;
        this.name = currentLowerCaseTableNames() != 0 ? cteName.toLowerCase(Locale.ROOT) : cteName;
        this.recursiveCteOutputs = recursiveCteOutputs != null ? ImmutableList.copyOf(recursiveCteOutputs)
                : ImmutableList.of();
        this.cteContextMap = ImmutableMap.of(name, this);
        this.previousCteContext = null;
    }

    private static int currentLowerCaseTableNames() {
        ConnectContext ctx = ConnectContext.get();
        if (ctx != null && ctx.getCurrentCatalog() != null) {
            return ctx.getCurrentCatalog().getLowerCaseTableNames();
        }
        return GlobalVariable.lowerCaseTableNames;
    }

    public void setRecursiveCteOutputs(List<Slot> recursiveCteOutputs) {
        this.recursiveCteOutputs = recursiveCteOutputs;
    }

    public List<Slot> getRecursiveCteOutputs() {
        return recursiveCteOutputs;
    }

    public void setAnalyzedPlan(LogicalPlan analyzedPlan) {
        this.analyzedPlan = analyzedPlan;
    }

    /**
     * Get for CTE reuse.
     */
    public Optional<LogicalPlan> getAnalyzedCTEPlan(String cteName) {
        if (!findCTEContext(cteName).isPresent()) {
            return Optional.empty();
        }
        return Optional.of(findCTEContext(cteName).get().analyzedPlan);
    }

    public Optional<LogicalPlan> getAnalyzedCTEPlan(CTEId id) {
        return findCTEContext(id).map(context -> context.analyzedPlan);
    }

    /** Finds the original binding even when a later name shadows it after case folding. */
    public Optional<CTEContext> findCTEContext(CTEId id) {
        if (id.equals(cteId)) {
            return Optional.of(this);
        }
        if (cteContextsById == null) {
            // Analysis is synchronous. Index binding objects once so updates remain visible
            // without copying every ancestor's id map at registration or rescanning it per slot.
            cteContextsById = new HashMap<>();
            for (CTEContext context = previousCteContext; context != null; context = context.previousCteContext) {
                cteContextsById.putIfAbsent(context.cteId, context);
            }
        }
        return Optional.ofNullable(cteContextsById.get(id));
    }

    /**
     * findCTEContext
     */
    public Optional<CTEContext> findCTEContext(String cteName) {
        if (currentLowerCaseTableNames() != 0) {
            cteName = cteName.toLowerCase(Locale.ROOT);
        }
        if (cteName.equals(name)) {
            return Optional.of(this);
        }
        CTEContext cteContext = cteContextMap.get(cteName);
        return Optional.ofNullable(cteContext);
    }

    public CTEId getCteId() {
        return cteId;
    }
}
