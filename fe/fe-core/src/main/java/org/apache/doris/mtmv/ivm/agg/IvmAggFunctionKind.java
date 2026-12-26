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

/**
 * User-visible aggregate function kind supported by IVM.
 *
 * <p>The same enum also names logical delta slots for COUNT/SUM/MIN/MAX. AVG is only a user-visible
 * function kind: its processor exposes SUM and COUNT delta slots instead of an AVG delta slot.
 */
public enum IvmAggFunctionKind {
    COUNT,
    SUM,
    AVG,
    BOOL_AND,
    BOOL_OR,
    TRUE_COUNT,
    MIN,
    MAX,
    MIN_TOPK,
    MAX_TOPK,
    /** Internal MIN/MAX helper states (COUNT_AT_MIN/MAX); never a visible aggregate function. */
    MIN_COUNT,
    MAX_COUNT,
    BITMAP_UNION,
    BITMAP_UNION_COUNT,
    ARRAY_AGG,
    COLLECT_LIST
}
