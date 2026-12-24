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

package org.apache.doris.nereids.trees.plans.commands.merge;

import com.google.common.collect.ImmutableList;

import java.util.List;

/** The three disjoint classes of MERGE actions, each preserving SQL order. */
public final class MergeClauses {
    private final List<MergeMatchedClause> matched;
    private final List<MergeNotMatchedClause> notMatched;
    private final List<MergeMatchedClause> notMatchedBySource;

    public MergeClauses(List<MergeMatchedClause> matched, List<MergeNotMatchedClause> notMatched,
            List<MergeMatchedClause> notMatchedBySource) {
        this.matched = ImmutableList.copyOf(matched);
        this.notMatched = ImmutableList.copyOf(notMatched);
        this.notMatchedBySource = ImmutableList.copyOf(notMatchedBySource);
    }

    public boolean hasStar() {
        return matched.stream().anyMatch(MergeMatchedClause::isStar)
                || notMatched.stream().anyMatch(MergeNotMatchedClause::isStar);
    }

    public List<MergeMatchedClause> getMatched() {
        return matched;
    }

    public List<MergeNotMatchedClause> getNotMatched() {
        return notMatched;
    }

    public List<MergeMatchedClause> getNotMatchedBySource() {
        return notMatchedBySource;
    }
}
