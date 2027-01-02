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

package org.apache.doris.mtmv.ivm.agg;

/** Persisted hidden state kind used by aggregate IVM. */
public enum IvmAggStateKey {
    COUNT,
    TRUE_COUNT,
    SUM,
    BITMAP_UNION,
    MIN_TOPK,
    MAX_TOPK,
    MIN_TOPK_BOUND,
    MAX_TOPK_BOUND,
    /**
     * The number of rows equal to the retained MIN/MAX extreme. Only an internal aggregate output:
     * with a top-K capacity of one it derives the {@link #MIN_TOPK}/{@link #MAX_TOPK} array in the
     * project above the aggregate and is not persisted as a column of its own.
     */
    MIN_COUNT,
    MAX_COUNT
}
