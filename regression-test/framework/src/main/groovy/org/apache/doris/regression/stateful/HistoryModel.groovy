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

package org.apache.doris.regression.stateful

/** Pure connector semantics. A fresh instance is used for validation and for each execution. */
interface HistoryModel {
    /** All recognized operation names, including those currently unavailable. */
    List<String> operations()

    boolean accepts(String op, Map options)

    /** Validate phase defaults (op == null) and each operation's overrides, even if never sampled. */
    void validateOptions(String op, Map options)

    /** Return a concrete JSON action using only the supplied random source and logical state. */
    Map generate(String op, Random random, Map options)

    /** Validate and advance the logical state. Reject illegal actions with IllegalArgumentException. */
    void apply(Map action)
}
