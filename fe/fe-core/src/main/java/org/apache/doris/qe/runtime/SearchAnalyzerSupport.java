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

package org.apache.doris.qe.runtime;

import org.apache.doris.catalog.Env;
import org.apache.doris.common.AnalysisException;
import org.apache.doris.common.UserException;
import org.apache.doris.nereids.NereidsPlanner;
import org.apache.doris.nereids.analyzer.UnboundFunction;
import org.apache.doris.nereids.trees.expressions.Expression;
import org.apache.doris.nereids.trees.expressions.functions.scalar.SearchDslParser;
import org.apache.doris.nereids.trees.expressions.literal.Literal;
import org.apache.doris.nereids.trees.expressions.literal.StringLikeLiteral;
import org.apache.doris.nereids.trees.plans.distribute.DistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.PipelineDistributedPlan;
import org.apache.doris.nereids.trees.plans.distribute.worker.BackendWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.DistributedPlanWorker;
import org.apache.doris.nereids.trees.plans.distribute.worker.job.AssignedJob;
import org.apache.doris.nereids.util.ExpressionUtils;
import org.apache.doris.qe.ConnectContext;
import org.apache.doris.system.Backend;

import java.util.Collection;

/** Keeps MATCH and SEARCH analyzer options away from backends that cannot run them. */
public final class SearchAnalyzerSupport {
    private SearchAnalyzerSupport() {
    }

    static boolean isSupported(DistributedPlanWorker worker) {
        return PipelineExecutionTaskBuilder.isInternalWorker(worker)
                && ((BackendWorker) worker).getBackend().isSearchAnalyzerSupported();
    }

    static IllegalStateException unsupported(long backendId) {
        return new IllegalStateException("MATCH and SEARCH analyzer options require an upgraded backend."
                + " Check backend " + backendId);
    }

    /**
     * Check every backend of the plan. A statement that deletes existing output calls this first, as the check
     * at dispatch would fail only after the deletion.
     */
    public static void checkBeforeDelete(NereidsPlanner planner) {
        if (!planner.getStatementContext().requiresSearchAnalyzer()) {
            return;
        }
        if (planner.getDistributedPlans() == null) {
            checkCurrentCluster();
            return;
        }
        for (DistributedPlan plan : planner.getDistributedPlans().values()) {
            for (AssignedJob job : ((PipelineDistributedPlan) plan).getInstanceJobs()) {
                if (!isSupported(job.getAssignedWorker())) {
                    throw unsupported(job.getAssignedWorker().id());
                }
            }
        }
    }

    /** EXPORT deletes existing output before it plans its queries, so check the unbound filter instead. */
    public static void checkBeforeDelete(Expression filter, Collection<Backend> backends) {
        if (!filter.anyMatch(node -> node instanceof UnboundFunction && hasAnalyzerOptions((UnboundFunction) node))) {
            return;
        }
        checkAlive(backends);
    }

    /** The legacy coordinator picks its workers late, so check every backend that it may use. */
    public static void checkCurrentCluster() {
        try {
            checkAlive(Env.getCurrentSystemInfo().getBackendsByCurrentCluster().values());
        } catch (AnalysisException e) {
            throw new IllegalStateException(e.getMessage(), e);
        }
    }

    private static void checkAlive(Collection<Backend> backends) {
        for (Backend backend : backends) {
            if (backend.isAlive() && !backend.isSearchAnalyzerSupported()) {
                throw unsupported(backend.getId());
            }
        }
    }

    private static boolean hasAnalyzerOptions(UnboundFunction function) {
        String name = function.getName().toLowerCase();
        if (function.arity() == 3) {
            return name.equals("match") || name.equals("match_any") || name.equals("match_all");
        }
        if (function.arity() != 2 || !name.equals("search")) {
            return false;
        }
        try {
            // SEARCH also accepts options computed from constants, as by CONCAT.
            Literal options = ExpressionUtils.analyzeAndFoldToLiteral(ConnectContext.get(), function.child(1));
            return options instanceof StringLikeLiteral
                    && SearchDslParser.hasAnalyzerOptions(((StringLikeLiteral) options).getStringValue());
        } catch (IllegalArgumentException | UserException e) {
            // The export task reports invalid options when it plans the query.
            return false;
        }
    }
}
